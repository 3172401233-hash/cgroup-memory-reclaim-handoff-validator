import unittest

from cgroup_reclaim_handoff.config import ReclaimConfig
from cgroup_reclaim_handoff.controller import MemoryReclaimController
from cgroup_reclaim_handoff.errors import MigrationVerificationFailed
from cgroup_reclaim_handoff.models import GenerationStatus, PageKind, Tier
from cgroup_reclaim_handoff.models import MembershipObservation
from cgroup_reclaim_handoff.verify import assert_invariants


class GenerationHandoffTests(unittest.TestCase):
    def setUp(self):
        self.config = ReclaimConfig(max_metadata_bytes=8 * 1024 * 1024)
        self.controller = MemoryReclaimController(self.config)
        self.old = self.controller.add_cgroup(
            "critical-api", Tier.CRITICAL, protected=True, epoch=1
        )
        self.new = self.controller.add_cgroup(
            "critical-api", Tier.CRITICAL, protected=True, epoch=2
        )
        self.controller.add_process(1001, "api", self.old.cgroup_id, self.old.token)

    def test_config_validates_thresholds(self):
        with self.assertRaises(ValueError):
            ReclaimConfig(throughput_floor_ratio=1.5).validate()
        with self.assertRaises(ValueError):
            ReclaimConfig(recovery_target_pages=999999, node_total_pages=10).validate()

    def test_process_move_is_atomic_and_idempotent(self):
        moved, changed = self.controller.move_process(1001, self.new.token)
        self.assertTrue(changed)
        self.assertEqual(moved.token, self.new.token)
        self.assertEqual(self.old.process_count, 0)
        self.assertEqual(self.new.process_count, 1)

        moved_again, changed_again = self.controller.move_process(1001, self.new.token)
        self.assertFalse(changed_again)
        self.assertEqual(moved_again.token, self.new.token)
        self.assertEqual(self.new.process_count, 1)
        assert_invariants(self.controller)

    def test_stale_membership_is_fenced_not_dual_counted(self):
        self.controller.move_process(1001, self.new.token)
        result = self.controller.reconcile_membership(
            [
                MembershipObservation(
                    pid=1001,
                    cgroup_id=self.old.cgroup_id,
                    token=self.old.token,
                    observed_at=1.0,
                )
            ]
        )
        self.assertEqual(result["stale"], 1)
        self.assertEqual(result["valid"], 0)
        process = self.controller.processes[1001]
        self.assertEqual(process.token, self.new.token)
        self.assertEqual(self.controller.ledger.metrics["stale_memberships_fenced"], 1)
        assert_invariants(self.controller)

    def test_page_migration_has_one_committed_authority(self):
        self.controller.add_page(
            42, PageKind.CLEAN_FILE, self.old.cgroup_id, self.old.token, owner_pid=1001
        )
        page = self.controller.migrate_page_now(42, self.new.token)
        self.assertEqual(page.owner_token, self.new.token)
        self.assertEqual(self.old.resident_pages, 0)
        self.assertEqual(self.new.resident_pages, 1)
        migration = next(iter(self.controller.migrations.values()))
        self.assertEqual(migration.state.value, "committed")
        assert_invariants(self.controller)

    def test_failed_checksum_rolls_back_page_authority(self):
        self.controller.add_page(
            43, PageKind.ANON, self.old.cgroup_id, self.old.token, owner_pid=1001
        )
        with self.assertRaises(MigrationVerificationFailed):
            self.controller.migrate_page_now(43, self.new.token, fault_checksum=True)
        page = self.controller.pages[43]
        self.assertEqual(page.owner_token, self.old.token)
        self.assertEqual(page.state.value, "resident")
        assert_invariants(self.controller)

    def test_config_reload_marks_old_generation_draining(self):
        controller = MemoryReclaimController(self.config)
        old = controller.add_cgroup("reload-group", Tier.BATCH, epoch=1)
        plan = controller.begin_config_reload(["reload-group"], at_time=2.0)
        self.assertEqual(controller.now, 2.0)
        self.assertEqual(old.status, GenerationStatus.DRAINING)
        latest = controller.generations[plan.new_tokens_by_cgroup["reload-group"]]
        self.assertEqual(latest.status, GenerationStatus.ACTIVE)
        self.assertEqual(latest.epoch, 2)


if __name__ == "__main__":
    unittest.main()
