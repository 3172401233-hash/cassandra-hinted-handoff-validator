import unittest

from cassandra_hinted_handoff_validator.chaos import run_chaos, run_chaos_suite


class ChaosTests(unittest.TestCase):
    def test_fixed_seeds_converge_within_bounds_and_budget(self):
        suite = run_chaos_suite(seeds=(1, 7, 42, 99, 2026), steps=120)
        self.assertTrue(suite["passed"], [
            (report["seed"], report["failures"], report["mismatches"], report["duplicate_applications"])
            for report in suite["reports"] if not report["passed"]
        ])
        for report in suite["reports"]:
            self.assertLessEqual(report["recovery"]["elapsed_ms"], 10_000)
            self.assertEqual(report["trace_dropped_events"], 0)
            self.assertTrue(report["bounded_check"]["passed"])

    def test_single_seed_has_actual_handoff_and_repair_activity(self):
        report = run_chaos(seed=42, steps=80)
        self.assertTrue(report["passed"])
        self.assertGreater(report["hint_count"], 0)
        self.assertGreater(report["repair_frames"], 0)


if __name__ == "__main__":
    unittest.main()
