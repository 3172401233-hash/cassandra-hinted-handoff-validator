import unittest

from cassandra_hinted_handoff_validator.bounded import MemoryLimits
from cassandra_hinted_handoff_validator.legacy import run_legacy_negative_control
from cassandra_hinted_handoff_validator.models import ColumnState, Operation
from cassandra_hinted_handoff_validator.performance import (
    PerformanceBudget,
    evaluate_latency_budget,
    run_modeled_benchmark,
)
from cassandra_hinted_handoff_validator.repair import RepairFrame, RepairManager
from cassandra_hinted_handoff_validator.storage import Replica
from cassandra_hinted_handoff_validator.topology import Topology, find_key_in_range


class RepairIsolationTests(unittest.TestCase):
    def setUp(self):
        self.topology = Topology()
        self.topology.add_node("n-source", generation=1)
        self.topology.add_node("n-target", generation=2)
        self.topology.add_range("R1", 0, 10_000_000, ["n-target", "n-source"])
        self.key = find_key_in_range(0, 10_000_000, "repair-test")
        self.manager = RepairManager(MemoryLimits(max_repair_ranges=8, max_repair_bytes=1024 * 1024))
        self.target = Replica("n-target", generation=2)
        self.task = self.manager.add_range(
            self.topology, "R1", target_node="n-target", source_nodes=("n-source",)
        )

    def test_mixed_generation_frame_is_rejected_atomically(self):
        mixed = RepairFrame(
            task_id=self.task.task_id,
            frame_id="mixed",
            repair_epoch=self.task.repair_epoch,
            range_id="R1",
            ring_revision=self.task.range.ring_revision,
            range_epoch=self.task.range.range_epoch,
            partition_key=self.key,
            token=self.topology.token_for_key(self.key),
            snapshot_epoch=self.task.range.ring_revision,
            columns=(
                ColumnState(self.key, "name", "w1", 10, "old", snapshot_epoch=1),
                ColumnState(self.key, "city", "w2", 20, "new", snapshot_epoch=2),
            ),
        ).with_checksum()

        result = self.manager.submit_frame(mixed, self.target)
        self.assertFalse(result.ok)
        self.assertIn("mixed snapshot generations", result.reason)
        self.assertFalse(self.target.read(self.key).exists)
        self.assertEqual(self.manager.total_rejected_frames, 1)

    def test_consistent_snapshot_applies_all_columns(self):
        source = Replica("n-source", generation=1)
        source.seed_column(
            self.key, "name", "w-good", 30, "consistent",
            topology_version=self.task.range.ring_revision,
            snapshot_epoch=self.task.range.ring_revision,
        )
        source.seed_column(
            self.key, "city", "w-good-city", 31, "city-value",
            topology_version=self.task.range.ring_revision,
            snapshot_epoch=self.task.range.ring_revision,
        )
        frame = self.manager.build_frame(self.task, source, self.key, self.topology.token_for_key)
        result = self.manager.submit_frame(frame, self.target)

        self.assertTrue(result.ok, result.reason)
        read = self.target.read(self.key)
        self.assertEqual({name: column.value for name, column in read.columns.items()},
                         {"name": "consistent", "city": "city-value"})

    def test_same_binding_coalesces_and_generation_change_supersedes(self):
        second = self.manager.add_range(
            self.topology, "R1", target_node="n-target", source_nodes=("n-source",)
        )
        self.assertEqual(second.task_id, self.task.task_id)
        self.assertEqual(self.task.coalesced_requests, 1)

        self.topology.bump_generation("n-target")
        updated = self.manager.add_range(
            self.topology, "R1", target_node="n-target", source_nodes=("n-source",)
        )
        self.assertNotEqual(updated.task_id, self.task.task_id)
        self.assertEqual(self.task.status.value, "SUPERSEDED")
        self.assertEqual(len(self.manager.pending_tasks()), 1)


class PerformanceBudgetTests(unittest.TestCase):
    def test_modeled_benchmark_meets_required_slos(self):
        report = run_modeled_benchmark(2_000)
        self.assertTrue(report["passed"])
        saturated = report["saturated_fault_window"]
        self.assertGreaterEqual(saturated["throughput_ratio"], 0.75)
        self.assertLessEqual(saturated["p99_increase_ratio"], 0.20)

    def test_budget_evaluator_thresholds(self):
        baseline = [1.0] * 1000
        degraded = [1.15] * 1000
        result = evaluate_latency_budget(baseline, degraded, PerformanceBudget())
        self.assertAlmostEqual(result["throughput_ratio"], 1 / 1.15, places=6)
        self.assertAlmostEqual(result["p99_increase_ratio"], 0.15, places=6)
        self.assertTrue(result["passed"])

    def test_legacy_negative_control_reproduces_all_bugs(self):
        report = run_legacy_negative_control()
        self.assertTrue(report.reproduced)
        self.assertGreaterEqual(report.duplicate_executions.get("legacy-retry-1", 0), 2)
        self.assertIn("k-delete", report.resurrected_keys)
        self.assertIn("legacy-hint-generation", report.silent_dropped_hints)
        self.assertEqual(len(report.mixed_partitions), 1)


if __name__ == "__main__":
    unittest.main()
