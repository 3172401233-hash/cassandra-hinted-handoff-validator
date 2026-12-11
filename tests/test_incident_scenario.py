import unittest

from cassandra_hinted_handoff_validator.scenario import run_incident
from cassandra_hinted_handoff_validator.bounded import MemoryLimits
from cassandra_hinted_handoff_validator.coordinator import HandoffCluster
from cassandra_hinted_handoff_validator.validator import SafetyValidator


class IncidentScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = run_incident()
        cls.cluster = cls.report.cluster

    def test_full_acceptance_report_passes(self):
        self.assertTrue(self.report.passed)
        self.assertTrue(self.report.validation.passed, self.report.validation.to_dict())
        self.assertTrue(self.report.performance["passed"])
        self.assertTrue(self.report.legacy.reproduced)

    def test_same_retry_and_late_hint_execute_once_per_new_owner(self):
        retry_hints = [
            hint for hint in self.cluster.hints.all()
            if hint.mutation.write_id == "w-retry-1"
        ]
        self.assertEqual(len(retry_hints), 1)
        hint = retry_hints[0]
        self.assertEqual(hint.binding.target_node, "n-old")
        self.assertEqual(hint.status.value, "REROUTED_DUPLICATE")

        # Client retry applied W1 to n-new once; late fenced replay is a no-op.
        self.assertEqual(self.cluster.replicas["n-new"].application_count("w-retry-1"), 1)
        self.assertEqual(self.cluster.replicas["n-b"].application_count("w-retry-1"), 1)
        read_new = self.cluster.read("n-new", self.report.keys["retry"])
        self.assertEqual(read_new.value, "retry-v1")

    def test_unretried_old_hint_is_safely_rerouted_and_applied(self):
        hint = next(h for h in self.cluster.hints.all() if h.mutation.write_id == "w-late-only")
        self.assertEqual(hint.status.value, "REROUTED_APPLIED")
        self.assertEqual(self.cluster.read("n-new", self.report.keys["late"]).value, "late-only-v1")
        self.assertEqual(self.cluster.replicas["n-new"].application_count("w-late-only"), 1)

    def test_delete_wins_over_reversed_old_update_hint(self):
        key = self.report.keys["delete"]
        for node_id in ("n-c", "n-b"):
            read = self.cluster.read(node_id, key)
            self.assertTrue(read.deleted, f"{node_id} did not retain tombstone")

        update_hint = next(h for h in self.cluster.hints.all() if h.mutation.write_id == "w-old-update")
        delete_hint = next(h for h in self.cluster.hints.all() if h.mutation.write_id == "w-delete-1")
        self.assertEqual(update_hint.status.value, "REROUTED_APPLIED")
        self.assertEqual(delete_hint.status.value, "REROUTED_APPLIED")

    def test_generation_changed_hint_is_not_silently_dropped(self):
        hint = next(h for h in self.cluster.hints.all() if h.mutation.write_id == "w-gen-1")
        self.assertEqual(hint.binding.target_generation, 1)
        self.assertEqual(self.cluster.topology.nodes.require("n-c").generation, 2)
        self.assertEqual(hint.status.value, "REROUTED_APPLIED")
        self.assertEqual(self.cluster.read("n-c", self.report.keys["generation"]).value, "gen-v1")
        fenced = [
            event for event in self.cluster.tracer.events("HINT_FENCED")
            if event.payload.get("hint_id") == hint.hint_id
        ]
        self.assertEqual(len(fenced), 1)
        self.assertIn("target_generation_changed", fenced[0].payload["reason"])

    def test_every_hint_is_terminal_and_traceable(self):
        self.assertEqual(self.cluster.hints.active(), [])
        self.assertEqual(len(self.cluster.replay_queue), 0)
        self.assertEqual(self.cluster.tracer.dropped_events, 0)
        dispositions = self.cluster.hints.dispositions()
        self.assertEqual(len(dispositions), 5)
        for disposition in dispositions:
            self.assertNotIn(disposition["status"], {"PENDING", "FENCED", "QUARANTINED"})

    def test_recovery_meets_ten_second_budget(self):
        recovery = self.report.recovery
        self.assertLessEqual(recovery.elapsed_ms, 10_000)
        self.assertTrue(recovery.within_deadline)
        self.assertEqual(recovery.remaining_active_hints, 0)

    def test_unaffected_range_still_serves_its_owner(self):
        key = self.report.keys["ok"]
        read = self.cluster.read("n-ok", key)
        self.assertFalse(read.deleted)
        self.assertEqual(read.value, "after-recovery")  # validator's post-recovery write


class HintCapacityBackpressureTests(unittest.TestCase):
    def test_hint_capacity_is_hard_and_does_not_silently_grow(self):
        from cassandra_hinted_handoff_validator.bounded import MemoryLimits
        from cassandra_hinted_handoff_validator.coordinator import HandoffCluster

        cluster = HandoffCluster(MemoryLimits(max_hints=1, max_hint_bytes=1024 * 1024))
        cluster.add_node("n-down")
        cluster.add_node("n-up")
        cluster.add_range("R1", 0, 10_000_000, ["n-down", "n-up"])
        cluster.take_down("n-down")
        cluster.write("k-one", value="one", write_id="w-one", timestamp=1)
        with self.assertRaises(Exception):
            cluster.write("k-two", value="two", write_id="w-two", timestamp=2)
        self.assertEqual(cluster.hints.watermark().items, 1)
        self.assertEqual(cluster.hints.watermark().rejected, 1)


class RecoveryScaleTests(unittest.TestCase):
    def test_thousand_hint_backlog_recovers_inside_ten_seconds_with_caps(self):
        limits = MemoryLimits(
            max_hints=2_000,
            max_hint_bytes=64 * 1024 * 1024,
            max_replay_items=2_000,
            max_replay_bytes=64 * 1024 * 1024,
            max_trace_events=20_000,
            max_trace_bytes=8 * 1024 * 1024,
        )
        cluster = HandoffCluster(limits)
        cluster.add_node("n-down", generation=1)
        cluster.add_node("n-up", generation=1)
        cluster.add_range("R1", 0, 10_000_000, ["n-down", "n-up"])
        cluster.take_down("n-down")

        backlog_size = 1_000
        for index in range(backlog_size):
            cluster.write(
                f"scale-key-{index}",
                value=f"value-{index}",
                write_id=f"scale-w-{index}",
                timestamp=1_000 + index,
            )

        cluster.bring_up("n-down", bump_generation=True)
        recovery = cluster.recover(deadline_ms=10_000.0, run_repair=False)

        self.assertTrue(recovery.within_deadline)
        self.assertLess(recovery.elapsed_ms, 10_000)
        self.assertEqual(recovery.hints_dispatched, backlog_size)
        self.assertEqual(recovery.replays_processed, backlog_size)
        self.assertEqual(recovery.hints_applied, backlog_size)
        self.assertEqual(cluster.hints.active(), [])
        self.assertEqual(len(cluster.replay_queue), 0)
        self.assertTrue(SafetyValidator.bounded_memory(cluster).passed)
        self.assertEqual(cluster.read("n-down", "scale-key-999").value, "value-999")
        self.assertEqual(cluster.read("n-down", "scale-key-0").value, "value-0")
        for index in range(backlog_size):
            self.assertEqual(cluster.replicas["n-down"].application_count(f"scale-w-{index}"), 1)


if __name__ == "__main__":
    unittest.main()
