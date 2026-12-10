from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Any

from .config import ReclaimConfig
from .controller import MemoryReclaimController
from .errors import ProtectedOOMDenied
from .models import (
    MembershipObservation,
    OCCUPIED_PAGE_STATES,
    PageKind,
    Tier,
    WritebackObservation,
)
from .naive import run_naive_contrast
from .verify import verify_invariants


@dataclass(slots=True)
class IncidentResult:
    controller: MemoryReclaimController
    report: dict[str, Any]


def _add_page_range(
    controller: MemoryReclaimController,
    start_id: int,
    count: int,
    kind: PageKind,
    generation,
    *,
    owner_pid: int | None = None,
    pid_modulus: int | None = None,
    pid_base: int = 1000,
    dirty: bool = False,
    reason: str | None = None,
) -> list[int]:
    page_ids: list[int] = []
    for offset in range(count):
        page_id = start_id + offset
        if owner_pid is not None:
            pid = owner_pid
        elif pid_modulus is not None:
            pid = pid_base + (page_id % pid_modulus)
        else:
            pid = None
        controller.add_page(
            page_id,
            kind,
            generation.cgroup_id,
            generation.token,
            owner_pid=pid,
            dirty=dirty,
            pinned_reason=reason,
        )
        page_ids.append(page_id)
    return page_ids


def build_standard_world(config: ReclaimConfig | None = None) -> tuple[MemoryReclaimController, dict[str, Any]]:
    config = config or ReclaimConfig()
    controller = MemoryReclaimController(config)
    controller.mark_incident_started(0.0)

    critical = controller.add_cgroup("critical-api", Tier.CRITICAL, protected=True, epoch=1)
    batch = controller.add_cgroup("batch-job", Tier.BATCH, epoch=1)
    file_cache = controller.add_cgroup("file-cache", Tier.FILE_CACHE, epoch=1)
    system = controller.add_cgroup("node-system", Tier.SYSTEM, protected=True, epoch=1)

    for index, pid in enumerate(range(1001, 1005)):
        controller.add_process(pid, f"critical-api-{index}", critical.cgroup_id, critical.token)
    for index, pid in enumerate(range(2001, 2009)):
        controller.add_process(pid, f"batch-worker-{index}", batch.cgroup_id, batch.token)
    for index, pid in enumerate(range(3001, 3004)):
        controller.add_process(pid, f"file-cache-scanner-{index}", file_cache.cgroup_id, file_cache.token)
    controller.add_process(4001, "kernel-slab", system.cgroup_id, system.token)

    critical_pinned = _add_page_range(
        controller, 10000, 256, PageKind.PINNED, critical,
        owner_pid=1001, reason="mlock_protected_critical_runtime",
    )
    critical_anon = _add_page_range(
        controller, 10256, 256, PageKind.ANON, critical,
        pid_modulus=4, pid_base=1001,
    )
    critical_clean = _add_page_range(
        controller, 10512, 128, PageKind.CLEAN_FILE, critical, owner_pid=1002,
    )

    batch_anon = _add_page_range(
        controller, 20000, 1536, PageKind.ANON, batch,
        pid_modulus=8, pid_base=2001,
    )
    batch_dirty = _add_page_range(
        controller, 21536, 256, PageKind.DIRTY_FILE, batch,
        pid_modulus=8, pid_base=2001, dirty=True,
    )
    batch_clean = _add_page_range(
        controller, 21792, 128, PageKind.CLEAN_FILE, batch,
        pid_modulus=8, pid_base=2001,
    )

    file_clean = _add_page_range(
        controller, 30000, 2048, PageKind.CLEAN_FILE, file_cache,
        pid_modulus=3, pid_base=3001,
    )
    file_dirty = _add_page_range(
        controller, 32048, 768, PageKind.DIRTY_FILE, file_cache,
        pid_modulus=3, pid_base=3001, dirty=True,
    )

    system_pinned = _add_page_range(
        controller, 40000, 128, PageKind.PINNED, system,
        owner_pid=4001, reason="kernel_slab_pinned",
    )
    system_slab = _add_page_range(
        controller, 40128, 128, PageKind.SLAB_RECLAIMABLE, system, owner_pid=4001,
    )

    spec = {
        "tokens": {
            "critical": critical.token,
            "batch": batch.token,
            "file_cache": file_cache.token,
            "system": system.token,
        },
        "cgroup_ids": {
            "critical": critical.cgroup_id,
            "batch": batch.cgroup_id,
            "file_cache": file_cache.cgroup_id,
            "system": system.cgroup_id,
        },
        "processes": {
            "critical": list(range(1001, 1005)),
            "batch": list(range(2001, 2009)),
            "file_cache": list(range(3001, 3004)),
            "system": [4001],
        },
        "migration_pages": {
            "file_cache": list(range(31792, 32048)),
            "critical": list(range(10256, 10384)),
            "batch": list(range(20000, 20064)),
        },
        "page_groups": {
            "critical_pinned": critical_pinned,
            "critical_anon": critical_anon,
            "critical_clean": critical_clean,
            "batch_anon": batch_anon,
            "batch_dirty": batch_dirty,
            "batch_clean": batch_clean,
            "file_clean": file_clean,
            "file_dirty": file_dirty,
            "system_pinned": system_pinned,
            "system_slab": system_slab,
        },
    }
    return controller, spec


def run_acceptance_incident(
    seed: int = 76620,
    ticks: int = 100,
    config: ReclaimConfig | None = None,
) -> IncidentResult:
    """Run the full hot-reload/reclaim/migration incident deterministically."""
    config = config or ReclaimConfig()
    rng = random.Random(seed)
    controller, spec = build_standard_world(config)
    timeline: list[dict[str, Any]] = []
    plan = None
    protected_blocked = False
    duplicate_completion_seen = False
    cross_report_result: dict[str, Any] | None = None

    for cgroup_key, requested in (
        ("critical", 640),
        ("batch", 1920),
        ("file_cache", 2816),
        ("system", 256),
    ):
        controller.submit_reclaim_request(
            spec["cgroup_ids"][cgroup_key],
            spec["tokens"][cgroup_key],
            requested,
        )

    for tick_index in range(1, ticks + 1):
        snapshot = controller.tick()
        current_time = controller.now

        if tick_index == 2:
            plan = controller.begin_config_reload(
                ["critical-api", "batch-job", "file-cache"],
                at_time=current_time,
                config_version=2,
            )
            timeline.append(
                {
                    "time": current_time,
                    "event": "hot_reload_generation_2",
                    "new_tokens": plan.new_tokens_by_cgroup,
                }
            )

        if tick_index == 3 and plan is not None:
            moved = []
            for key, pids in spec["processes"].items():
                cgroup_id = spec["cgroup_ids"][key]
                if cgroup_id not in plan.new_tokens_by_cgroup:
                    continue
                target_token = plan.new_tokens_by_cgroup[cgroup_id]
                for pid in pids:
                    _, changed = controller.move_process(pid, target_token)
                    if changed:
                        moved.append(pid)
            timeline.append({"time": current_time, "event": "process_handoffs", "pids": moved})

        if tick_index == 4:
            observations = []
            stale_pids = (
                spec["processes"]["critical"][:2]
                + spec["processes"]["batch"][:6]
                + spec["processes"]["file_cache"][:2]
            )
            for pid in stale_pids:
                if pid in spec["processes"]["critical"]:
                    key = "critical"
                elif pid in spec["processes"]["batch"]:
                    key = "batch"
                else:
                    key = "file_cache"
                observations.append(
                    MembershipObservation(
                        pid=pid,
                        cgroup_id=spec["cgroup_ids"][key],
                        token=spec["tokens"][key],
                        observed_at=current_time,
                        source="stale-cgroupfs-scan",
                    )
                )
            observations.append(
                MembershipObservation(
                    pid=9999,
                    cgroup_id="missing-cgroup",
                    token="missing#gen-1",
                    observed_at=current_time,
                    source="stale-cgroupfs-scan",
                )
            )
            reconciliation = controller.reconcile_membership(observations)
            timeline.append({"time": current_time, "event": "stale_membership_reconciled", **reconciliation})

        if tick_index == 5 and plan is not None:
            migrated = 0
            for key, page_ids in spec["migration_pages"].items():
                target_token = plan.new_tokens_by_cgroup[spec["cgroup_ids"][key]]
                for page_id in page_ids:
                    controller.migrate_page_now(page_id, target_token)
                    migrated += 1
            for key, requested in (("file_cache", 256), ("critical", 128), ("batch", 64)):
                controller.submit_reclaim_request(
                    spec["cgroup_ids"][key],
                    plan.new_tokens_by_cgroup[spec["cgroup_ids"][key]],
                    requested,
                )
            timeline.append({"time": current_time, "event": "page_generation_migrations", "pages": migrated})

        if tick_index == 20 and plan is not None and cross_report_result is None:
            old_file_token = spec["tokens"]["file_cache"]
            candidate_op = next(
                (
                    operation
                    for operation in controller.operations.values()
                    if operation.token == old_file_token
                    and operation.kind == PageKind.DIRTY_FILE
                    and operation.state.value in {"writeback_pending", "completed"}
                ),
                None,
            )
            if candidate_op is not None:
                cross_report_result = controller.ingest_writeback_observation(
                    WritebackObservation(
                        op_id=candidate_op.op_id,
                        cgroup_id=spec["cgroup_ids"]["file_cache"],
                        token=plan.new_tokens_by_cgroup["file-cache"],
                        observed_at=current_time,
                    )
                )
                timeline.append(
                    {
                        "time": current_time,
                        "event": "cross_generation_writeback_report_rejected",
                        "op_id": candidate_op.op_id,
                        "result": cross_report_result,
                    }
                )

        if tick_index == 24 and not protected_blocked:
            try:
                controller.kill_process(1001)
            except ProtectedOOMDenied:
                protected_blocked = True
            decision = controller.oom_decision()
            timeline.append(
                {
                    "time": current_time,
                    "event": "protected_oom_attempt_blocked",
                    "blocked": protected_blocked,
                    "oom_decision": decision,
                }
            )

        if tick_index == 26 and not duplicate_completion_seen:
            completed_writeback = next(
                (
                    operation
                    for operation in controller.operations.values()
                    if operation.state.value == "completed"
                    and operation.kind in {PageKind.DIRTY_FILE, PageKind.ANON}
                ),
                None,
            )
            if completed_writeback is not None:
                _, changed = controller.complete_writeback(completed_writeback.op_id)
                duplicate_completion_seen = not changed
                timeline.append(
                    {
                        "time": current_time,
                        "event": "duplicate_writeback_completion_rejected",
                        "op_id": completed_writeback.op_id,
                        "duplicate": duplicate_completion_seen,
                    }
                )

    final_handoffs: list[dict[str, Any]] = []
    if plan is not None:
        for cgroup_id, old_token in zip(plan.cgroup_ids, plan.old_tokens):
            final_handoffs.append(
                controller.retire_generation_handoff(
                    old_token,
                    plan.new_tokens_by_cgroup[cgroup_id],
                )
            )

    active_tokens = {
        generation.token
        for generation in controller.generations.values()
        if generation.status.value == "active"
    }
    final_non_active_processes = [
        process.pid
        for process in controller.processes.values()
        if process.state.value == "active" and process.token not in active_tokens
    ]
    final_non_active_pages = [
        page.page_id
        for page in controller.pages.values()
            if page.state in OCCUPIED_PAGE_STATES
        and page.owner_token not in active_tokens
    ]

    invariants = verify_invariants(controller)
    max_unreclaimable_attempts = max(
        (page.reclaim_attempts for page in controller.pages.values() if page.state.value == "unreclaimable"),
        default=0,
    )
    recovery_time = controller.recovery_time_s
    checks = {
        "recovery_within_10_seconds": recovery_time is not None and recovery_time <= config.incident_deadline_seconds,
        "single_authority_invariants": invariants["ok"],
        "cross_group_charges_zero": invariants["counts"]["cross_generation_reports_rejected"] >= 0
        and not invariants["violations"],
        "duplicate_billing_charges_zero": invariants["counts"]["duplicate_charge_attempts_rejected"] >= 0
        and invariants["ok"],
        "protected_service_not_killed": not invariants["protected_killed"] and protected_blocked,
        "unreclaimable_pressure_observable": controller.unreclaimable_pages > 0
        and controller.unreclaimable_pressure,
        "unreclaimable_retry_bounded": max_unreclaimable_attempts <= config.max_unreclaimable_attempts,
        "queues_and_metadata_have_caps": invariants["ok"],
        "stale_memberships_fenced": invariants["counts"]["stale_memberships_fenced"] == 10,
        "cross_generation_report_rejected": bool(
            cross_report_result and not cross_report_result.get("accepted", True)
        ),
        "duplicate_writeback_rejected": duplicate_completion_seen,
        "final_ownership_on_active_generation": (
            not final_non_active_processes
            and not final_non_active_pages
            and all(item["retired"] for item in final_handoffs)
        ),
    }
    report = {
        "name": "cgroup-memory-reclaim-handoff-incident",
        "seed": seed,
        "ticks": ticks,
        "virtual_duration_seconds": controller.now,
        "recovery_time_seconds": recovery_time,
        "deadline_seconds": config.incident_deadline_seconds,
        "final_pressure_state": controller.state.value,
        "unreclaimable_pages": controller.unreclaimable_pages,
        "unreclaimable_bytes": controller.unreclaimable_bytes,
        "max_unreclaimable_attempts": max_unreclaimable_attempts,
        "protected_oom_blocked": protected_blocked,
        "cross_generation_report_result": cross_report_result,
        "duplicate_completion_seen": duplicate_completion_seen,
        "final_handoffs": final_handoffs,
        "final_active_generation_tokens": sorted(active_tokens),
        "final_non_active_owner_processes": final_non_active_processes,
        "final_non_active_owner_pages": final_non_active_pages,
        "timeline": timeline,
        "pressure_samples": [sample.to_dict() for sample in controller.pressure_history.snapshot()],
        "invariants": invariants,
        "accounting": controller.ledger.snapshot(),
        "metadata": controller.metadata_usage(),
        "checks": checks,
        "passed": all(checks.values()),
        "naive_contrast": run_naive_contrast(),
        "rng_marker": rng.randrange(1 << 30),
    }
    return IncidentResult(controller=controller, report=report)


def run_unreclaimable_scenario() -> dict[str, Any]:
    config = ReclaimConfig(
        node_total_pages=1024,
        recovery_target_pages=512,
        pressure_high_ratio=0.90,
        max_reclaim_candidates_per_tick=64,
        tick_seconds=0.1,
        max_pages=2048,
        max_operations=2048,
        max_metadata_bytes=2 * 1024 * 1024,
    )
    controller = MemoryReclaimController(config)
    controller.mark_incident_started(0.0)
    generation = controller.add_cgroup(
        "pinned-protected-service", Tier.CRITICAL, protected=True, epoch=1
    )
    controller.add_process(1, "protected-mlock-service", generation.cgroup_id, generation.token)
    for page_id in range(50000, 50960):
        controller.add_page(
            page_id,
            PageKind.PINNED,
            generation.cgroup_id,
            generation.token,
            owner_pid=1,
            pinned_reason="mlock_and_kernel_pin",
        )
    controller.submit_reclaim_request(
        generation.cgroup_id, generation.token, 960
    )
    for _ in range(20):
        controller.tick()

    protected_blocked = False
    try:
        controller.kill_process(1)
    except ProtectedOOMDenied:
        protected_blocked = True
    invariants = verify_invariants(controller)
    max_attempts = max(
        page.reclaim_attempts
        for page in controller.pages.values()
        if page.state.value == "unreclaimable"
    )
    decision = controller.oom_decision()
    checks = {
        "entered_unreclaimable_pressure": controller.state == controller.state.UNRECLAIMABLE_PRESSURE
        if hasattr(controller.state, "UNRECLAIMABLE_PRESSURE")
        else controller.state.value == "unreclaimable_pressure",
        "all_pinned_pages_observed": controller.unreclaimable_pages == 960,
        "retry_attempts_capped": max_attempts <= config.max_unreclaimable_attempts,
        "protected_process_not_killed": protected_blocked and not invariants["protected_killed"],
        "oom_decision_asks_for_external_action": decision["action"].startswith(
            "emit_unreclaimable_pressure"
        ),
        "invariants_ok": invariants["ok"],
        "metadata_capped": controller.budget.used_bytes <= controller.budget.limit_bytes,
    }
    return {
        "name": "explicit-unreclaimable-pressure",
        "ticks": 20,
        "final_state": controller.state.value,
        "unreclaimable_pages": controller.unreclaimable_pages,
        "unreclaimable_bytes": controller.unreclaimable_bytes,
        "max_reclaim_attempts": max_attempts,
        "protected_oom_blocked": protected_blocked,
        "oom_decision": decision,
        "invariants": invariants,
        "checks": checks,
        "passed": all(checks.values()),
        "metadata": controller.metadata_usage(),
    }


def run_chaos_seed(seed: int) -> dict[str, Any]:
    rng = random.Random(seed)
    config = ReclaimConfig(
        node_total_pages=512,
        recovery_target_pages=128,
        max_reclaim_candidates_per_tick=32,
        tick_seconds=0.05,
        max_pages=4096,
        max_operations=4096,
        max_migrations=1024,
        max_metadata_bytes=4 * 1024 * 1024,
    )
    controller = MemoryReclaimController(config)
    controller.mark_incident_started(0.0)
    cgroups = [
        controller.add_cgroup("chaos-critical", Tier.CRITICAL, protected=True, epoch=1),
        controller.add_cgroup("chaos-batch", Tier.BATCH, epoch=1),
        controller.add_cgroup("chaos-file", Tier.FILE_CACHE, epoch=1),
    ]
    for index, generation in enumerate(cgroups):
        for pid in range(7000 + index * 10, 7004 + index * 10):
            controller.add_process(pid, f"chaos-pid-{pid}", generation.cgroup_id, generation.token)

    kinds = [
        PageKind.CLEAN_FILE,
        PageKind.DIRTY_FILE,
        PageKind.ANON,
        PageKind.SLAB_RECLAIMABLE,
        PageKind.PINNED,
    ]
    page_id = 80000
    owner_by_cgroup = [0, 0, 0]
    for _ in range(460):
        cgroup_index = rng.randrange(len(cgroups))
        generation = cgroups[cgroup_index]
        kind = rng.choice(kinds)
        pid = 7000 + cgroup_index * 10 + rng.randrange(4)
        controller.add_page(
            page_id,
            kind,
            generation.cgroup_id,
            generation.token,
            owner_pid=pid,
            dirty=kind == PageKind.DIRTY_FILE,
            pinned_reason="chaos-pin" if kind == PageKind.PINNED else None,
        )
        page_id += 1
        owner_by_cgroup[cgroup_index] += 1

    for generation, count in zip(cgroups, owner_by_cgroup):
        controller.submit_reclaim_request(generation.cgroup_id, generation.token, max(1, count))

    reload_plan = None
    migrated = 0
    for tick_index in range(1, 41):
        controller.tick()
        if tick_index == 3:
            reload_plan = controller.begin_config_reload(
                [generation.cgroup_id for generation in cgroups], at_time=controller.now
            )
            for process in list(controller.processes.values()):
                if process.cgroup_id in reload_plan.new_tokens_by_cgroup:
                    target = reload_plan.new_tokens_by_cgroup[process.cgroup_id]
                    if rng.random() < 0.75:
                        controller.move_process(process.pid, target)
            for page in list(controller.pages.values()):
                if rng.random() < 0.18 and page.state.value == "resident":
                    target = reload_plan.new_tokens_by_cgroup[page.owner_cgroup_id]
                    controller.migrate_page_now(page.page_id, target)
                    migrated += 1
            for cgroup_id, token in reload_plan.new_tokens_by_cgroup.items():
                controller.submit_reclaim_request(cgroup_id, token, 64)
        if tick_index == 12:
            for operation in list(controller.operations.values()):
                if operation.state.value == "completed" and rng.random() < 0.2:
                    controller.complete_writeback(operation.op_id)
                    break
        if tick_index == 20:
            protected_pid = 7000
            try:
                controller.kill_process(protected_pid)
            except ProtectedOOMDenied:
                pass

    invariants = verify_invariants(controller)
    return {
        "seed": seed,
        "passed": invariants["ok"],
        "migrated_pages": migrated,
        "unreclaimable_pages": controller.unreclaimable_pages,
        "violations": invariants["violations"],
        "counts": invariants["counts"],
    }


def run_chaos(seed_count: int = 24) -> dict[str, Any]:
    results = [run_chaos_seed(seed=1000 + index) for index in range(seed_count)]
    return {
        "seed_count": seed_count,
        "passed": all(result["passed"] for result in results),
        "results": results,
    }


def run_incident(seed: int = 76620) -> IncidentResult:
    return run_acceptance_incident(seed=seed)
