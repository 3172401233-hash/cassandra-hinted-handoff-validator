"""Bounded hinted-hand-off registry."""

from __future__ import annotations

from collections import Counter
from typing import Dict, Iterable, List, Optional, Tuple

from .bounded import BoundedRegistry, MemoryLimits, Watermark
from .models import Hint, HintStatus, Mutation, TopologyBinding


class HintStore:
    def __init__(self, limits: Optional[MemoryLimits] = None):
        self.limits = limits or MemoryLimits()
        self.registry = BoundedRegistry[Hint](
            "hinted_handoffs",
            self.limits.max_hints,
            self.limits.max_hint_bytes,
        )
        self.next_seq = 0

    def add(self, mutation: Mutation, binding: TopologyBinding, created_at_ms: int = 0,
            hint_id: Optional[str] = None) -> Hint:
        self.next_seq += 1
        hint = Hint(
            hint_id=hint_id or f"hint-{self.next_seq:06d}",
            mutation=mutation,
            binding=binding,
            created_seq=self.next_seq,
            created_at_ms=created_at_ms,
        )
        self.registry.put(hint.hint_id, hint)
        return hint

    def get(self, hint_id: str) -> Optional[Hint]:
        return self.registry.get(hint_id)

    def require(self, hint_id: str) -> Hint:
        return self.registry.require(hint_id)

    def all(self) -> List[Hint]:
        return sorted(self.registry.values(), key=lambda hint: (hint.created_seq, hint.hint_id))

    def for_target(self, node_id: str) -> List[Hint]:
        return [hint for hint in self.all() if hint.binding.target_node == node_id]

    def active(self) -> List[Hint]:
        terminal = {
            HintStatus.APPLIED,
            HintStatus.DUPLICATE,
            HintStatus.REROUTED_APPLIED,
            HintStatus.REROUTED_DUPLICATE,
            HintStatus.STALE_VERSION,
        }
        return [hint for hint in self.all() if hint.status not in terminal]

    def mark(self, hint: Hint, status: HintStatus, reason: Optional[str] = None,
             resolution: Optional[str] = None) -> Hint:
        hint.status = status
        if reason is not None:
            hint.last_reason = reason
        if resolution is not None:
            hint.resolution = resolution
        return hint

    def status_counts(self) -> Dict[str, int]:
        return dict(Counter(hint.status.value for hint in self.registry.values()))

    def dispositions(self) -> List[Dict[str, object]]:
        return [
            {
                "hint_id": hint.hint_id,
                "write_id": hint.mutation.write_id,
                "key": hint.mutation.key,
                "target_node": hint.binding.target_node,
                "target_generation": hint.binding.target_generation,
                "range_id": hint.binding.range_id,
                "ring_revision": hint.binding.topology_version,
                "range_epoch": hint.binding.range_epoch,
                "status": hint.status.value,
                "reason": hint.last_reason,
                "resolution": hint.resolution,
                "attempts": hint.attempts,
            }
            for hint in self.all()
        ]

    def watermark(self) -> Watermark:
        return self.registry.watermark()
