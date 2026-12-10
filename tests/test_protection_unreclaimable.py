import unittest

from cgroup_reclaim_handoff.config import ReclaimConfig
from cgroup_reclaim_handoff.controller import MemoryReclaimController
from cgroup_reclaim_handoff.errors import ProtectedOOMDenied
from cgroup_reclaim_handoff.models import PageKind, Tier
from cgroup_reclaim_handoff.scenario import run_unreclaimable_scenario
from cgroup_reclaim_handoff.verify import assert_invariants


class ProtectionAndUnreclaimableTests(unittest.TestCase):
    def test_protected_process_cannot_be_oom_killed(self):
        controller = MemoryReclaimController(ReclaimConfig(max_metadata_bytes=8 * 1024 * 1024))
        protected = controller.add_cgroup(
            "critical", Tier.CRITICAL, protected=True
        )
        controller.add_process(1001, "protected-api", protected.cgroup_id, protected.token)
        controller.add_page(
            1, PageKind.PINNED, protected.cgroup_id, protected.token,
            owner_pid=1001, pinned_reason="mlock",
        )
        with self.assertRaises(ProtectedOOMDenied):
            controller.kill_process(1001)
        self.assertEqual(controller.processes[1001].state.value, "active")
        self.assertEqual(controller.metrics["protected_oom_kills_blocked"], 1)
        assert_invariants(controller)

    def test_oom_victim_selection_excludes_protected(self):
        controller = MemoryReclaimController(ReclaimConfig(max_metadata_bytes=8 * 1024 * 1024))
        critical = controller.add_cgroup("critical", Tier.CRITICAL, protected=True)
        batch = controller.add_cgroup("batch", Tier.BATCH)
        controller.add_process(1001, "critical", critical.cgroup_id, critical.token)
        controller.add_process(2001, "batch", batch.cgroup_id, batch.token)
        for page_id in range(10):
            controller.add_page(
                1000 + page_id, PageKind.ANON, critical.cgroup_id, critical.token, owner_pid=1001
            )
        for page_id in range(20):
            controller.add_page(
                2000 + page_id, PageKind.ANON, batch.cgroup_id, batch.token, owner_pid=2001
            )
        victim = controller.select_oom_victim()
        self.assertIsNotNone(victim)
        self.assertEqual(victim["pid"], 2001)

    def test_unreclaimable_page_is_observed_and_not_retried_forever(self):
        config = ReclaimConfig(max_unreclaimable_attempts=1, max_metadata_bytes=8 * 1024 * 1024)
        controller = MemoryReclaimController(config)
        group = controller.add_cgroup("pinned", Tier.CRITICAL, protected=True)
        controller.add_process(1, "pinned-service", group.cgroup_id, group.token)
        controller.add_page(
                9, PageKind.PINNED, group.cgroup_id, group.token,
                owner_pid=1, pinned_reason="device_pin",
        )
        controller.submit_reclaim_request(group.cgroup_id, group.token, 1)
        controller.schedule_reclaim()
        page = controller.pages[9]
        self.assertEqual(page.state.value, "unreclaimable")
        self.assertEqual(page.reclaim_attempts, 1)
        before = controller.unreclaimable_pages
        controller.schedule_reclaim()
        controller.tick()
        self.assertEqual(controller.unreclaimable_pages, before)
        self.assertTrue(controller.unreclaimable_pressure)
        self.assertTrue(any(alert.kind == "unreclaimable_memory" for alert in controller.alerts))
        assert_invariants(controller)

    def test_dedicated_unreclaimable_scenario_passes_contract(self):
        report = run_unreclaimable_scenario()
        self.assertTrue(report["passed"], report["checks"])
        self.assertEqual(report["unreclaimable_pages"], 960)
        self.assertEqual(report["max_reclaim_attempts"], 1)
        self.assertTrue(report["protected_oom_blocked"])
        self.assertEqual(report["final_state"], "unreclaimable_pressure")


if __name__ == "__main__":
    unittest.main()
