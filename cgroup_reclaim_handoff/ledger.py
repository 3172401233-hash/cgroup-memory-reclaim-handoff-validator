from __future__ import annotations

from collections import defaultdict
from typing import Any

from .bounded import BoundedMap, BoundedRing, MemoryBudget
from .config import ReclaimConfig
from .models import GenerationAccounting, ReclaimOperation


class ReclaimLedger:
    """Idempotent accounting with generation-scoped counters."""

    def __init__(self, config: ReclaimConfig, budget: MemoryBudget):
        self.config = config
        self.budget = budget
        self.generation_counters = BoundedMap(
            "generation_accounting", config.max_cgroup_generations * 4, budget
        )
        self.charged_operation_ids = BoundedMap(
            "charged_operation_ids", config.max_charge_keys, budget
        )
        self.history = BoundedRing(config.max_terminal_records)
        self.events = BoundedRing(config.max_event_log)
        self.metrics: dict[str, int] = defaultdict(int)

    def counters(self, token: str) -> GenerationAccounting:
        counters = self.generation_counters.get(token)
        if counters is None:
            counters = GenerationAccounting(token=token)
            self.generation_counters.put(token, counters)
        return counters

    def charge_completed(self, operation: ReclaimOperation) -> bool:
        """Charge one completed reclaim exactly once.

        Returns False when the operation was already charged.
        """
        if operation.charged or operation.op_id in self.charged_operation_ids:
            operation.charged = True
            self.metrics["duplicate_charge_attempts_rejected"] += 1
            return False

        operation.charged = True
        self.charged_operation_ids.put(operation.op_id, operation.op_id)
        counters = self.counters(operation.token)
        counters.reclaimed_pages += 1
        counters.reclaimed_bytes += operation.bytes
        if operation.kind.value in {"dirty_file", "anon"}:
            counters.writeback_pages += 1
            counters.writeback_bytes += operation.bytes
        self.metrics["charged_reclaim_operations"] += 1
        self.metrics["charged_reclaim_pages"] += 1
        self.metrics["charged_reclaim_bytes"] += operation.bytes
        self.history.append(
            {
                "op_id": operation.op_id,
                "page_id": operation.page_id,
                "token": operation.token,
                "cgroup_id": operation.cgroup_id,
                "kind": operation.kind.value,
                "bytes": operation.bytes,
            }
        )
        return True

    def record_duplicate_completion(self, operation: ReclaimOperation) -> None:
        self.metrics["duplicate_writeback_completions_rejected"] += 1
        self.counters(operation.token).duplicate_completions_rejected += 1
        self.events.append(
            {
                "type": "duplicate_writeback_completion",
                "op_id": operation.op_id,
                "token": operation.token,
                "page_id": operation.page_id,
            }
        )

    def record_cross_generation_report(
        self,
        *,
        op_id: str,
        source_token: str,
        reported_token: str,
        cgroup_id: str,
    ) -> None:
        self.metrics["cross_generation_reports_rejected"] += 1
        self.counters(source_token).cross_generation_reports += 1
        self.events.append(
            {
                "type": "cross_generation_writeback_report_rejected",
                "op_id": op_id,
                "source_token": source_token,
                "reported_token": reported_token,
                "cgroup_id": cgroup_id,
            }
        )

    def record_stale_membership(self, pid: int, expected_token: str, observed_token: str) -> None:
        self.metrics["stale_memberships_fenced"] += 1
        self.events.append(
            {
                "type": "stale_membership_fenced",
                "pid": pid,
                "expected_token": expected_token,
                "observed_token": observed_token,
            }
        )

    def record_unreclaimable(self, page_id: int, token: str, reason: str, bytes_: int) -> None:
        self.metrics["unreclaimable_pages"] += 1
        self.metrics["unreclaimable_bytes"] += bytes_
        self.counters(token).unreclaimable_pages += 1
        self.events.append(
            {
                "type": "unreclaimable_page_observed",
                "page_id": page_id,
                "token": token,
                "reason": reason,
                "bytes": bytes_,
            }
        )

    def snapshot(self) -> dict[str, Any]:
        return {
            "metrics": dict(self.metrics),
            "generation_accounting": [
                self.generation_counters[token].to_dict()
                for token in self.generation_counters.keys()
            ],
            "history_size": len(self.history),
            "event_log_size": len(self.events),
        }
