from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Any


@dataclass
class LegacyReclaimPath:
    """Small scripted model of the failure mode described in the task.

    This class is intentionally not the validator's safety path. It keys
    accounting by cgroup name instead of an immutable generation token and
    has no OOM protection or unreclaimable retry cap.
    """

    memberships: dict[str, set[int]] = field(default_factory=lambda: defaultdict(set))
    billing: Counter[str] = field(default_factory=Counter)
    writeback_operations: dict[str, str] = field(default_factory=dict)
    killed_pids: list[int] = field(default_factory=list)
    retry_attempts: int = 0
    duplicate_billing: int = 0
    cross_generation_billing: int = 0

    def assign_process(self, pid: int, cgroup_name: str) -> None:
        self.memberships[cgroup_name].add(pid)

    def hot_reload_keeps_stale_scan(self, moved_pids: list[int], old_name: str, new_name: str) -> int:
        double_counted = 0
        for pid in moved_pids:
            self.assign_process(pid, old_name)
            self.assign_process(pid, new_name)
            if pid in self.memberships[old_name] and pid in self.memberships[new_name]:
                double_counted += 1
        return double_counted

    def start_writeback(self, writeback_id: str, cgroup_name: str, generation: str) -> None:
        self.writeback_operations[writeback_id] = generation
        self.billing[f"{cgroup_name}:start:{generation}"] += 1

    def complete_writeback(self, writeback_id: str, cgroup_name: str, current_generation: str, *, replay: bool = False) -> None:
        owner_generation = self.writeback_operations[writeback_id]
        if owner_generation != current_generation:
            self.cross_generation_billing += 1
        key = f"{cgroup_name}:complete:{current_generation}"
        self.billing[key] += 1
        if replay:
            self.billing[key] += 1
            self.duplicate_billing += 1

    def oom_kill_first(self, pids: list[int], protected_pids: set[int]) -> int:
        for pid in pids:
            self.killed_pids.append(pid)
            return pid
        return -1

    def retry_unreclaimable_forever(self, pages: int, demonstration_ticks: int = 120) -> int:
        for _ in range(demonstration_ticks):
            self.retry_attempts += pages
        return self.retry_attempts


def run_naive_contrast() -> dict[str, Any]:
    legacy = LegacyReclaimPath()

    critical_pids = list(range(1001, 1005))
    batch_pids = list(range(2001, 2009))
    file_pids = list(range(3001, 3004))
    for pid in critical_pids:
        legacy.assign_process(pid, "critical-api")
    for pid in batch_pids:
        legacy.assign_process(pid, "batch-job")
    for pid in file_pids:
        legacy.assign_process(pid, "file-cache")

    moved = critical_pids[:2] + batch_pids[:6] + file_pids[:2]
    double_processes = legacy.hot_reload_keeps_stale_scan(
        moved, "critical-api#gen-1", "critical-api#gen-2"
    )
    double_processes += legacy.hot_reload_keeps_stale_scan(
        batch_pids[:6], "batch-job#gen-1", "batch-job#gen-2"
    )
    double_processes += legacy.hot_reload_keeps_stale_scan(
        file_pids[:2], "file-cache#gen-1", "file-cache#gen-2"
    )

    writeback_ids = [f"wb-old-{index:03d}" for index in range(8)]
    for index, writeback_id in enumerate(writeback_ids):
        legacy.start_writeback(writeback_id, "file-cache", "file-cache#gen-1")
        legacy.complete_writeback(
            writeback_id,
            "file-cache",
            "file-cache#gen-2",
            replay=(index % 2 == 0),
        )
    duplicate_writeback_billing = legacy.duplicate_billing + len(writeback_ids)

    victim = legacy.oom_kill_first(critical_pids + batch_pids, set(critical_pids))
    retry_attempts = legacy.retry_unreclaimable_forever(pages=384)

    failures = [
        {"name": "stale_process_double_count", "value": double_processes},
        {"name": "cross_generation_writeback_billing", "value": legacy.cross_generation_billing},
        {"name": "duplicate_writeback_billing", "value": duplicate_writeback_billing},
        {"name": "protected_service_oom_kill", "value": victim},
        {"name": "unbounded_unreclaimable_retry_attempts", "value": retry_attempts},
    ]
    return {
        "implementation": "legacy-name-only contrast fixture",
        "safe_controller_is_not_this_implementation": True,
        "double_process_memberships": double_processes,
        "cross_generation_writeback_billing": legacy.cross_generation_billing,
        "duplicate_writeback_billing": duplicate_writeback_billing,
        "protected_oom_kill_pid": victim,
        "unreclaimable_retry_attempts_in_demonstration": retry_attempts,
        "would_retry_indefinitely": True,
        "converged": False,
        "failures": failures,
    }
