import unittest

from cassandra_hinted_handoff_validator.bounded import (
    BoundedQueue,
    BoundedRegistry,
    CapacityExceeded,
    MemoryLimits,
)
from cassandra_hinted_handoff_validator.hints import HintStore
from cassandra_hinted_handoff_validator.models import Mutation, Operation, TopologyBinding
from cassandra_hinted_handoff_validator.topology import Topology, find_key_in_range


class BoundedMemoryTests(unittest.TestCase):
    def test_queue_enforces_item_and_byte_caps(self):
        queue = BoundedQueue("test", max_items=2, max_bytes=10_000)
        queue.add("a")
        queue.add("bb")
        with self.assertRaises(CapacityExceeded):
            queue.add("ccc")
        watermark = queue.watermark()
        self.assertEqual(watermark.items, 2)
        self.assertLessEqual(watermark.items, watermark.max_items)
        self.assertLessEqual(watermark.bytes, watermark.max_bytes)

    def test_registry_enforces_byte_cap(self):
        registry = BoundedRegistry("test", max_items=10, max_bytes=200)
        registry.put("a", "x" * 100)
        with self.assertRaises(CapacityExceeded):
            registry.put("b", "y" * 1000)
        self.assertIn("a", registry)
        self.assertNotIn("b", registry)

    def test_hint_store_has_real_caps_and_rejects_overflow(self):
        limits = MemoryLimits(max_hints=1, max_hint_bytes=1024 * 1024)
        store = HintStore(limits)
        mutation = Mutation("w1", "k", Operation.PUT, 1, {"value": "v"})
        bound = TopologyBinding(1, "R", 1, 0, 10, "n1", 1, 0)
        store.add(mutation, bound)
        with self.assertRaises(CapacityExceeded):
            store.add(mutation, bound)
        self.assertEqual(store.watermark().items, 1)

    def test_memory_limits_are_positive(self):
        with self.assertRaises(ValueError):
            MemoryLimits(max_hints=0).validate()


class TokenRingFencingTests(unittest.TestCase):
    def setUp(self):
        self.topology = Topology()
        self.topology.add_node("n-old", generation=1)
        self.topology.add_node("n-new", generation=1)
        self.topology.add_node("n-c", generation=1)
        self.topology.add_range("R1", 0, 5_000_000, ["n-old", "n-c"])
        self.key = find_key_in_range(0, 5_000_000, "ring-key")

    def test_key_resolves_to_deterministic_range(self):
        first = self.topology.binding_for_slot(self.key, 0)
        second = self.topology.binding_for_slot(self.key, 0)
        self.assertEqual(first, second)
        self.assertEqual(first.target_node, "n-old")

    def test_reassignment_fences_old_binding(self):
        old_binding = self.topology.binding_for_slot(self.key, 0)
        self.topology.reassign_range("R1", ["n-new", "n-c"], "replace owner")
        current = self.topology.binding_for_slot(self.key, 0)

        self.assertNotEqual(old_binding, current)
        self.assertEqual(current.target_node, "n-new")
        self.assertGreater(current.range_epoch, old_binding.range_epoch)
        self.assertGreater(current.topology_version, old_binding.topology_version)
        self.assertFalse(self.topology.is_current_binding(old_binding))
        self.assertTrue(self.topology.is_current_binding(current))

    def test_node_generation_bump_fences_hint(self):
        old_binding = self.topology.binding_for_target(self.key, "n-c")
        self.topology.bump_generation("n-c")
        current = self.topology.binding_for_target(self.key, "n-c")
        self.assertNotEqual(old_binding.target_generation, current.target_generation)
        self.assertFalse(self.topology.is_current_binding(old_binding))
        self.assertTrue(self.topology.is_current_binding(current))


if __name__ == "__main__":
    unittest.main()
