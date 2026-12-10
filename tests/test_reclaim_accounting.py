import unittest

from cgroup_reclaim_handoff.bounded import BoundedQueue, MemoryBudget
from cgroup_reclaim_handoff.config import ReclaimConfig
from cgroup_reclaim_handoff.controller import MemoryReclaimController
from cgroup_reclaim_handoff.errors import CapacityExceeded
from cgroup_reclaim_handoff.models import (
    PageKind,
    WritebackObservation,
    Tier,
)
from cgroup_reclaim_handoff.verify import assert_invariants


class ReclaimAccountingTests(unittest.TestCase):
    def setUp(self):
        self.config = ReclaimConfig(max_metadata_bytes=8 * 1024 * 1024)
        self.controller = MemoryReclaimController(self.config)
        self.a = self.controller.add_cgroup("group-a", Tier.BATCH, epoch=1)
        self.b = self.controller.add_cgroup("group-b", Tier.FILE_CACHE, epoch=1)

    def test_clean_page_is_charged_once(self):
        self.controller.add_page(1, PageKind.CLEAN_FILE, self.a.cgroup_id, self.a.token)
        request = self.controller.submit_reclaim_request(
            self.a.cgroup_id, self.a.token, 1
        )
        started = self.controller.schedule_reclaim()
        self.assertEqual(started, 1)
        self.assertEqual(self.controller.pages[1].state.value, "reclaimed")
        self.assertEqual(self.controller.ledger.metrics["charged_reclaim_pages"], 1)
        self.assertEqual(request.accepted_pages, 1)
        self.controller.schedule_reclaim()
        self.assertEqual(self.controller.ledger.metrics["charged_reclaim_pages"], 1)
        assert_invariants(self.controller)

    def test_dirty_writeback_completion_is_idempotent(self):
        config = ReclaimConfig(
            tick_seconds=0.1,
            writeback_latency_ticks=2,
            max_metadata_bytes=8 * 1024 * 1024,
        )
        controller = MemoryReclaimController(config)
        group = controller.add_cgroup("dirty", Tier.FILE_CACHE)
        controller.add_page(7, PageKind.DIRTY_FILE, group.cgroup_id, group.token, dirty=True)
        controller.submit_reclaim_request(group.cgroup_id, group.token, 1)
        controller.schedule_reclaim()
        operation = next(iter(controller.operations.values()))
        self.assertEqual(operation.state.value, "writeback_pending")

        controller.now = 0.1
        self.assertEqual(controller.complete_due_writebacks(), 0)
        controller.now = 0.2
        self.assertEqual(controller.complete_due_writebacks(), 1)
        self.assertEqual(controller.pages[7].state.value, "reclaimed")

        _, changed = controller.complete_writeback(operation.op_id)
        self.assertFalse(changed)
        self.assertEqual(
            controller.ledger.metrics["duplicate_writeback_completions_rejected"], 1
        )
        self.assertEqual(controller.ledger.metrics["charged_reclaim_pages"], 1)
        assert_invariants(controller)

    def test_writeback_report_from_new_generation_is_rejected(self):
        self.controller.add_page(8, PageKind.DIRTY_FILE, self.a.cgroup_id, self.a.token, dirty=True)
        self.controller.submit_reclaim_request(self.a.cgroup_id, self.a.token, 1)
        self.controller.schedule_reclaim()
        operation = next(iter(self.controller.operations.values()))
        new_generation = self.controller.add_cgroup(
            "group-a", Tier.BATCH, epoch=2
        )
        result = self.controller.ingest_writeback_observation(
            WritebackObservation(
                op_id=operation.op_id,
                cgroup_id=self.a.cgroup_id,
                token=new_generation.token,
                observed_at=1.0,
            )
        )
        self.assertFalse(result["accepted"])
        self.assertEqual(result["reason"], "generation_mismatch")
        self.assertEqual(
            self.controller.ledger.metrics["cross_generation_reports_rejected"], 1
        )
        self.assertIsNone(self.controller.ledger.generation_counters.get(new_generation.token))
        assert_invariants(self.controller)

    def test_reclaim_never_crosses_cgroup_ownership(self):
        self.controller.add_page(11, PageKind.CLEAN_FILE, self.a.cgroup_id, self.a.token)
        self.controller.add_page(12, PageKind.CLEAN_FILE, self.b.cgroup_id, self.b.token)
        self.controller.submit_reclaim_request(self.a.cgroup_id, self.a.token, 1)
        self.controller.schedule_reclaim()
        self.assertEqual(self.controller.pages[11].state.value, "reclaimed")
        self.assertEqual(self.controller.pages[12].state.value, "resident")
        accounting_a = self.controller.ledger.counters(self.a.token)
        accounting_b = self.controller.ledger.counters(self.b.token)
        self.assertEqual(accounting_a.reclaimed_pages, 1)
        self.assertEqual(accounting_b.reclaimed_pages, 0)
        assert_invariants(self.controller)

    def test_bounded_queue_hard_capacity(self):
        queue = BoundedQueue("test-queue", 1, MemoryBudget(10_000))
        queue.push("first")
        with self.assertRaises(CapacityExceeded):
            queue.push("second")

    def test_registry_entry_cap_is_enforced(self):
        config = ReclaimConfig(max_pages=1, max_metadata_bytes=16 * 1024 * 1024)
        controller = MemoryReclaimController(config)
        group = controller.add_cgroup("cap", Tier.BATCH)
        controller.add_page(1, PageKind.CLEAN_FILE, group.cgroup_id, group.token)
        with self.assertRaises(CapacityExceeded):
            controller.add_page(2, PageKind.CLEAN_FILE, group.cgroup_id, group.token)


if __name__ == "__main__":
    unittest.main()
