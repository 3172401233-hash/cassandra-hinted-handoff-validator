import unittest

from cassandra_hinted_handoff_validator.models import Mutation, Operation, TopologyBinding
from cassandra_hinted_handoff_validator.storage import Replica


def binding(node_id="n1", generation=1):
    return TopologyBinding(1, "R1", 1, 0, 1000, node_id, generation, 0)


class StorageVersionTests(unittest.TestCase):
    def setUp(self):
        self.replica = Replica("n1", generation=1)

    def test_same_write_id_is_applied_once(self):
        mutation = Mutation("w1", "k", Operation.PUT, 100, {"value": "v1"})
        first = self.replica.apply_mutation(mutation, binding())
        second = self.replica.apply_mutation(mutation, binding())

        self.assertEqual(first.state.value, "APPLIED")
        self.assertEqual(second.state.value, "DUPLICATE")
        self.assertEqual(self.replica.application_count("w1"), 1)
        self.assertEqual(self.replica.read("k").value, "v1")

    def test_old_update_after_delete_does_not_resurrect(self):
        delete = Mutation("d1", "k", Operation.DELETE, 200)
        old_update = Mutation("u1", "k", Operation.PUT, 100, {"value": "old"})

        delete_outcome = self.replica.apply_mutation(delete, binding())
        stale_outcome = self.replica.apply_mutation(old_update, binding())

        self.assertEqual(delete_outcome.state.value, "APPLIED")
        self.assertEqual(stale_outcome.state.value, "STALE_TOMBSTONE")
        read = self.replica.read("k")
        self.assertTrue(read.deleted)
        self.assertIsNone(read.value)

    def test_reversed_replay_order_is_safe(self):
        old_update = Mutation("u1", "k", Operation.PUT, 100, {"value": "old"})
        delete = Mutation("d1", "k", Operation.DELETE, 200)

        self.replica.apply_mutation(delete, binding())
        outcome = self.replica.apply_mutation(old_update, binding())

        self.assertEqual(outcome.state.value, "STALE_TOMBSTONE")
        self.assertTrue(self.replica.read("k").deleted)

    def test_newer_write_after_tombstone_is_visible(self):
        self.replica.apply_mutation(
            Mutation("d1", "k", Operation.DELETE, 100), binding()
        )
        outcome = self.replica.apply_mutation(
            Mutation("u2", "k", Operation.PUT, 200, {"value": "new"}), binding()
        )

        self.assertEqual(outcome.state.value, "APPLIED")
        self.assertEqual(self.replica.read("k").value, "new")

    def test_late_old_delete_cannot_remove_newer_column(self):
        self.replica.apply_mutation(
            Mutation("u-new", "k", Operation.PUT, 200, {"value": "new"}), binding()
        )
        outcome = self.replica.apply_mutation(
            Mutation("d-old", "k", Operation.DELETE, 100), binding()
        )

        self.assertEqual(outcome.state.value, "STALE_TOMBSTONE")
        read = self.replica.read("k")
        self.assertFalse(read.deleted)
        self.assertEqual(read.value, "new")

    def test_same_write_id_with_different_payload_conflicts(self):
        first = Mutation("w1", "k", Operation.PUT, 100, {"value": "a"})
        second = Mutation("w1", "k", Operation.PUT, 100, {"value": "b"})
        self.replica.apply_mutation(first, binding())
        outcome = self.replica.apply_mutation(second, binding())
        self.assertEqual(outcome.state.value, "IDEMPOTENCY_CONFLICT")
        self.assertEqual(self.replica.read("k").value, "a")

    def test_binding_generation_mismatch_is_rejected(self):
        mutation = Mutation("w1", "k", Operation.PUT, 100, {"value": "a"})
        outcome = self.replica.apply_mutation(mutation, binding(generation=2))
        self.assertEqual(outcome.state.value, "BINDING_REJECTED")
        self.assertFalse(self.replica.read("k").exists)

    def test_repair_columns_reconcile_by_timestamp(self):
        from cassandra_hinted_handoff_validator.models import ColumnState

        columns = (
            ColumnState("k", "name", "w-name", 300, "new-name", snapshot_epoch=2),
            ColumnState("k", "city", "w-city", 200, "old-city", snapshot_epoch=2),
        )
        outcome = self.replica.apply_repair_columns("k", columns, binding())
        self.assertEqual(outcome.state.value, "APPLIED")
        read = self.replica.read("k")
        self.assertEqual({name: column.value for name, column in read.columns.items()},
                         {"name": "new-name", "city": "old-city"})


if __name__ == "__main__":
    unittest.main()
