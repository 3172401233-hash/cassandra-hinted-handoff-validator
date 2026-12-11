"""Bounded priority replay queue for generation-fenced hint reroutes."""

from __future__ import annotations

import heapq
from typing import Dict, List, Optional, Tuple

from .bounded import ENTRY_OVERHEAD_BYTES, CapacityExceeded, MemoryLimits, Watermark, byte_size
from .models import ReplayEnvelope


class ReplayQueue:
    """Priority queue ordered by logical version, then write identity.

    Ordering by version prevents a deliberately delayed older update from
    being applied after a newer delete. The replica still performs version
    reconciliation as the final defense.
    """

    def __init__(self, limits: Optional[MemoryLimits] = None):
        self.limits = limits or MemoryLimits()
        self._heap: List[Tuple[int, str, int, ReplayEnvelope]] = []
        self._costs: Dict[str, int] = {}
        self._bytes = 0
        self.rejected = 0
        self.coalesced = 0
        self.high_water_items = 0
        self.high_water_bytes = 0
        self.next_seq = 0

    def push(self, envelope: ReplayEnvelope, coalesce_key: Optional[str] = None) -> bool:
        key = coalesce_key or envelope.coalesce_key
        if key in self._costs:
            self.coalesced += 1
            return False
        cost = envelope.memory_bytes + ENTRY_OVERHEAD_BYTES
        if len(self._heap) >= self.limits.max_replay_items:
            self.rejected += 1
            raise CapacityExceeded(f"replay queue item cap {self.limits.max_replay_items} reached")
        if self._bytes + cost > self.limits.max_replay_bytes:
            self.rejected += 1
            raise CapacityExceeded(f"replay queue byte cap {self.limits.max_replay_bytes} reached")
        self.next_seq += 1
        heap_key = (
            envelope.mutation.timestamp,
            envelope.mutation.write_id,
            envelope.enqueued_seq or self.next_seq,
        )
        heapq.heappush(self._heap, (heap_key[0], heap_key[1], heap_key[2], envelope))
        self._costs[key] = cost
        envelope.coalesce_key = key
        self._bytes += cost
        self.high_water_items = max(self.high_water_items, len(self._heap))
        self.high_water_bytes = max(self.high_water_bytes, self._bytes)
        return True

    def pop(self) -> Optional[ReplayEnvelope]:
        if not self._heap:
            return None
        _, _, _, envelope = heapq.heappop(self._heap)
        cost = self._costs.pop(envelope.coalesce_key, envelope.memory_bytes + ENTRY_OVERHEAD_BYTES)
        self._bytes -= cost
        return envelope

    def __len__(self) -> int:
        return len(self._heap)

    def pending(self) -> List[ReplayEnvelope]:
        return [item[3] for item in sorted(self._heap, key=lambda item: item[:3])]

    def watermark(self) -> Watermark:
        return Watermark(
            "replay_queue",
            len(self._heap),
            self.limits.max_replay_items,
            self._bytes,
            self.limits.max_replay_bytes,
            self.rejected,
            self.high_water_items,
            self.high_water_bytes,
        )
