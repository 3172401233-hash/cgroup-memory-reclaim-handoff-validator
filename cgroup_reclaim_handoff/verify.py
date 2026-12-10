from __future__ import annotations

from typing import Any

from .controller import MemoryReclaimController
from .models import OCCUPIED_PAGE_STATES, OperationState, PageState, ProcessState


def verify_invariants(controller: MemoryReclaimController) -> dict[str, Any]:
    """Check the hard safety invariants on a live controller."""

    violations: list[str] = []
    config = controller.config

    for token, generation in controller.generations.items():
        if generation.token != token:
            violations.append(f"generation map key {token!r} != token {generation.token!r}")
        if len(controller.generations) > config.max_cgroup_generations:
            violations.append("generation registry exceeds max_cgroup_generations")

    active_process_counts: dict[str, int] = {}
    protected_killed: list[int] = []
    for pid, process in controller.processes.items():
        if process.pid != pid:
            violations.append(f"process map key {pid} != pid {process.pid}")
        generation = controller.generations.get(process.token)
        if generation is None:
            violations.append(f"process {pid} points to missing generation {process.token}")
            continue
        if generation.cgroup_id != process.cgroup_id:
            violations.append(
                f"process {pid} cgroup {process.cgroup_id} != generation cgroup "
                f"{generation.cgroup_id}"
            )
        if process.state == ProcessState.ACTIVE:
            active_process_counts[process.token] = active_process_counts.get(process.token, 0) + 1
        if process.protected and process.state == ProcessState.KILLED:
            protected_killed.append(pid)

    for token, generation in controller.generations.items():
        expected = active_process_counts.get(token, 0)
        if generation.process_count != expected:
            violations.append(
                f"generation {token} process_count {generation.process_count} != "
                f"authoritative active processes {expected}"
            )

    occupied_page_counts: dict[str, int] = {}
    for page_id, page in controller.pages.items():
        if page.page_id != page_id:
            violations.append(f"page map key {page_id} != page_id {page.page_id}")
        generation = controller.generations.get(page.owner_token)
        if generation is None:
            violations.append(f"page {page_id} points to missing generation {page.owner_token}")
            continue
        if generation.cgroup_id != page.owner_cgroup_id:
            violations.append(
                f"page {page_id} owner cgroup {page.owner_cgroup_id} != "
                f"generation cgroup {generation.cgroup_id}"
            )
        if page.state in OCCUPIED_PAGE_STATES:
            occupied_page_counts[page.owner_token] = occupied_page_counts.get(page.owner_token, 0) + 1
        if page.state == PageState.MIGRATING:
            migration_id = page.migration_id
            migration = controller.migrations.get(migration_id or "")
            if migration is None:
                violations.append(f"page {page_id} is migrating without migration record")
            elif migration.page_id != page.page_id:
                violations.append(f"page {page_id} bound to wrong migration {migration.migration_id}")
            elif migration.source_token != page.owner_token:
                violations.append(
                    f"migration {migration.migration_id} source {migration.source_token} "
                    f"!= page owner {page.owner_token}"
                )

    for token, generation in controller.generations.items():
        expected = occupied_page_counts.get(token, 0)
        if generation.resident_pages != expected:
            violations.append(
                f"generation {token} resident_pages {generation.resident_pages} != "
                f"occupied pages {expected}"
            )

    for migration_id, migration in controller.migrations.items():
        if migration.migration_id != migration_id:
            violations.append(f"migration map key {migration_id} != id {migration.migration_id}")
        source = controller.generations.get(migration.source_token)
        target = controller.generations.get(migration.target_token)
        if source is None or target is None:
            violations.append(f"migration {migration_id} references missing generation")
            continue
        page = controller.pages.get(migration.page_id)
        if page is None:
            violations.append(f"migration {migration_id} references missing page {migration.page_id}")
            continue
        if migration.state.value == "committed":
            if page.owner_token != migration.target_token:
                violations.append(
                    f"committed migration {migration_id} page owner is {page.owner_token}, "
                    f"expected {migration.target_token}"
                )
        elif migration.state.value == "failed":
            if page.state != PageState.RESIDENT:
                violations.append(f"failed migration {migration_id} did not return page to resident")
        elif page.state != PageState.MIGRATING:
            violations.append(
                f"active migration {migration_id} but page {page.page_id} state {page.state.value}"
            )

    completed_by_token: dict[str, int] = {}
    charged_by_token: dict[str, int] = {}
    for operation_id, operation in controller.operations.items():
        if operation.op_id != operation_id:
            violations.append(f"operation map key {operation_id} != id {operation.op_id}")
        generation = controller.generations.get(operation.token)
        if generation is None:
            violations.append(f"operation {operation_id} references missing generation {operation.token}")
        elif generation.cgroup_id != operation.cgroup_id:
            violations.append(f"operation {operation_id} crosses cgroup identity")
        page = controller.pages.get(operation.page_id)
        if operation.state == OperationState.COMPLETED:
            completed_by_token[operation.token] = completed_by_token.get(operation.token, 0) + 1
            if not operation.charged or operation.op_id not in controller.ledger.charged_operation_ids:
                violations.append(f"completed operation {operation_id} was not charged exactly once")
            if page is not None and page.owner_token != operation.token:
                violations.append(
                    f"completed operation {operation_id} charged to {operation.token} but "
                    f"page owner is {page.owner_token}"
                )
            charged_by_token[operation.token] = charged_by_token.get(operation.token, 0) + 1
        if operation.charged and operation.state != OperationState.COMPLETED:
            violations.append(f"operation {operation_id} charged before completion")

    for token, count in completed_by_token.items():
        accounting = controller.ledger.generation_counters.get(token)
        if accounting is None or accounting.reclaimed_pages != count:
            actual = accounting.reclaimed_pages if accounting else None
            violations.append(
                f"ledger {token} reclaimed_pages {actual} != completed operations {count}"
            )

    if protected_killed:
        violations.append(f"protected processes were killed: {protected_killed}")
    if controller.metrics.get("protected_oom_kills_blocked", 0) < 0:
        violations.append("protected OOM block counter is negative")

    if len(controller.request_queue) > config.max_queued_requests:
        violations.append("request queue exceeds configured cap")
    if len(controller.writeback_queue) > config.max_writeback_in_flight:
        violations.append("writeback queue exceeds configured cap")
    if controller.budget.used_bytes > controller.budget.limit_bytes:
        violations.append("shared metadata byte budget exceeded")
    if len(controller.processes) > config.max_processes:
        violations.append("process registry exceeds entry cap")
    if len(controller.pages) > config.max_pages:
        violations.append("page registry exceeds entry cap")
    if len(controller.operations) > config.max_operations:
        violations.append("operation registry exceeds entry cap")
    if len(controller.migrations) > config.max_migrations:
        violations.append("migration registry exceeds entry cap")

    duplicate_charges = controller.ledger.metrics.get("duplicate_charge_attempts_rejected", 0)
    result = {
        "ok": not violations,
        "violations": violations,
        "protected_killed": protected_killed,
        "counts": {
            "generations": len(controller.generations),
            "processes": len(controller.processes),
            "pages": len(controller.pages),
            "operations": len(controller.operations),
            "migrations": len(controller.migrations),
            "request_queue": len(controller.request_queue),
            "writeback_queue": len(controller.writeback_queue),
            "completed_operations": sum(completed_by_token.values()),
            "charged_operations": sum(charged_by_token.values()),
            "unreclaimable_pages": controller.unreclaimable_pages,
            "metadata_used_bytes": controller.budget.used_bytes,
            "metadata_peak_bytes": controller.budget.peak_bytes,
            "metadata_limit_bytes": controller.budget.limit_bytes,
            "duplicate_charge_attempts_rejected": duplicate_charges,
            "cross_generation_reports_rejected": controller.ledger.metrics.get(
                "cross_generation_reports_rejected", 0
            ),
            "stale_memberships_fenced": controller.ledger.metrics.get(
                "stale_memberships_fenced", 0
            ),
            "protected_oom_kills_blocked": controller.metrics.get(
                "protected_oom_kills_blocked", 0
            ),
        },
    }
    return result


def assert_invariants(controller: MemoryReclaimController) -> dict[str, Any]:
    result = verify_invariants(controller)
    if not result["ok"]:
        raise AssertionError("; ".join(result["violations"]))
    return result
