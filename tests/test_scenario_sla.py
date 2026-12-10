import unittest

from cgroup_reclaim_handoff.naive import run_naive_contrast
from cgroup_reclaim_handoff.performance import benchmark_performance
from cgroup_reclaim_handoff.scenario import run_acceptance_incident, run_chaos


class ScenarioAndSLATests(unittest.TestCase):
    def test_standard_incident_meets_all_contracts(self):
        result = run_acceptance_incident(seed=76620, ticks=80)
        report = result.report
        self.assertTrue(report["passed"], report["checks"])
        self.assertIsNotNone(report["recovery_time_seconds"])
        self.assertLessEqual(report["recovery_time_seconds"], 10.0)
        self.assertTrue(report["invariants"]["ok"], report["invariants"]["violations"])
        self.assertEqual(report["invariants"]["counts"]["stale_memberships_fenced"], 10)
        self.assertGreaterEqual(
            report["invariants"]["counts"]["cross_generation_reports_rejected"], 1
        )
        self.assertTrue(report["protected_oom_blocked"])
        self.assertGreater(report["unreclaimable_pages"], 0)

    def test_chaos_seeds_maintain_invariants(self):
        chaos = run_chaos(seed_count=12)
        self.assertTrue(chaos["passed"], [r["violations"] for r in chaos["results"] if not r["passed"]])
        self.assertEqual(chaos["seed_count"], 12)

    def test_performance_contract(self):
        performance = benchmark_performance()
        self.assertTrue(performance["passed"], performance["checks"])
        self.assertGreaterEqual(performance["throughput_ratio"], 0.75)
        self.assertLessEqual(performance["p99_ratio"], 1.20)
        self.assertGreater(performance["wall_ownership_hotpath"]["p99_us"], 0)

    def test_naive_contrast_reproduces_original_failure_modes(self):
        naive = run_naive_contrast()
        self.assertEqual(naive["protected_oom_kill_pid"], 1001)
        self.assertGreater(naive["double_process_memberships"], 0)
        self.assertGreater(naive["duplicate_writeback_billing"], 0)
        self.assertGreater(naive["cross_generation_writeback_billing"], 0)
        self.assertTrue(naive["would_retry_indefinitely"])
        self.assertFalse(naive["converged"])


if __name__ == "__main__":
    unittest.main()
