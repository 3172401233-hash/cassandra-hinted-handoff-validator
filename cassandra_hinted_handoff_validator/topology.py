"""Deterministic token ring, node generations and fenced ownership views."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .bounded import BoundedQueue, BoundedRegistry, byte_size
from .models import TopologyBinding, canonical_json

TOKEN_SPACE = 10_000_000


def token_for_key(key: str, token_space: int = TOKEN_SPACE) -> int:
    digest = hashlib.blake2b(str(key).encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % token_space


def find_key_in_range(start: int, end: int, prefix: str = "key",
                       token_space: int = TOKEN_SPACE, max_attempts: int = 100_000) -> str:
    for index in range(max_attempts):
        key = f"{prefix}-{index}"
        token = token_for_key(key, token_space)
        if start <= token < end:
            return key
    raise RuntimeError(f"no key found in token range [{start}, {end})")


@dataclass
class NodeInfo:
    node_id: str
    generation: int = 1
    status: str = "UP"
    address: str = "in-process"

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 64


@dataclass
class TokenRangeState:
    range_id: str
    start: int
    end: int
    placements: Tuple[str, ...]
    epoch: int = 1

    def __post_init__(self) -> None:
        if self.start < 0 or self.end > TOKEN_SPACE or self.start >= self.end:
            raise ValueError(f"invalid token range {self.range_id}: [{self.start}, {self.end})")
        if not self.placements:
            raise ValueError(f"range {self.range_id} requires at least one replica")
        object.__setattr__(self, "placements", tuple(self.placements))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "range_id": self.range_id,
            "start": self.start,
            "end": self.end,
            "placements": list(self.placements),
            "epoch": self.epoch,
        }

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 96


@dataclass
class PlacementView:
    key: str
    token: int
    range: TokenRangeState
    nodes: Tuple[NodeInfo, ...]

    def binding(self, slot: int) -> TopologyBinding:
        node = self.nodes[slot]
        return TopologyBinding(
            topology_version=0,  # filled by Topology.binding_for_slot
            range_id=self.range.range_id,
            range_epoch=self.range.epoch,
            start=self.range.start,
            end=self.range.end,
            target_node=node.node_id,
            target_generation=node.generation,
            slot=slot,
        )


class Topology:
    """Token ring plus node generation directory.

    ``version`` is the monotonic topology/fencing revision. A ring reassignment
    increments it and the affected range epoch; a node restart increments the
    node generation and topology version.
    """

    def __init__(self, max_nodes: int = 64, max_ranges: int = 128,
                 max_ownership_bytes: int = 1024 * 1024,
                 max_change_events: int = 512):
        self.version = 1
        self.nodes = BoundedRegistry[NodeInfo]("token_ownership_nodes", max_nodes, max_ownership_bytes)
        self.ranges = BoundedRegistry[TokenRangeState]("token_ownership_ranges", max_ranges, max_ownership_bytes)
        self.changes = BoundedQueue[Dict[str, Any]]("token_ownership_changes", max_change_events, max_ownership_bytes)
        self.change_seq = 0

    def _event(self, event_type: str, details: Dict[str, Any]) -> Dict[str, Any]:
        self.change_seq += 1
        event = {
            "seq": self.change_seq,
            "topology_version": self.version,
            "type": event_type,
            **details,
        }
        self.changes.add(event, size=byte_size(event) + 64)
        return event

    def token_for_key(self, key: str) -> int:
        return token_for_key(key, TOKEN_SPACE)

    def add_node(self, node_id: str, generation: int = 1, status: str = "UP") -> NodeInfo:
        node = NodeInfo(node_id=node_id, generation=generation, status=status)
        self.nodes.put(node_id, node)
        self._event("NODE_ADDED", {"node_id": node_id, "generation": generation, "status": status})
        return node

    def add_range(self, range_id: str, start: int, end: int, placements: Sequence[str]) -> TokenRangeState:
        for node_id in placements:
            if node_id not in self.nodes:
                raise KeyError(f"placement node {node_id!r} is not registered")
        for existing in self.ranges.values():
            if start < existing.end and existing.start < end:
                raise ValueError(f"range {range_id} overlaps {existing.range_id}")
        state = TokenRangeState(range_id, start, end, tuple(placements))
        self.ranges.put(range_id, state)
        self._event(
            "RANGE_ADDED",
            {"range_id": range_id, "start": start, "end": end, "placements": list(placements), "epoch": state.epoch},
        )
        return state

    def bump_generation(self, node_id: str, status: str = "UP") -> NodeInfo:
        node = self.nodes.require(node_id)
        node.generation += 1
        node.status = status
        self.version += 1
        self._event(
            "NODE_GENERATION_CHANGED",
            {"node_id": node_id, "generation": node.generation, "status": status},
        )
        return node

    def set_status(self, node_id: str, status: str) -> NodeInfo:
        node = self.nodes.require(node_id)
        node.status = status
        self.version += 1
        self._event("NODE_STATUS_CHANGED", {"node_id": node_id, "status": status})
        return node

    def reassign_range(self, range_id: str, placements: Sequence[str], reason: str) -> TokenRangeState:
        for node_id in placements:
            if node_id not in self.nodes:
                raise KeyError(f"placement node {node_id!r} is not registered")
        current = self.ranges.require(range_id)
        updated = TokenRangeState(
            range_id=current.range_id,
            start=current.start,
            end=current.end,
            placements=tuple(placements),
            epoch=current.epoch + 1,
        )
        self.ranges.put(range_id, updated, replace=True)
        self.version += 1
        self._event(
            "RANGE_REASSIGNED",
            {
                "range_id": range_id,
                "old_placements": list(current.placements),
                "new_placements": list(updated.placements),
                "range_epoch": updated.epoch,
                "reason": reason,
            },
        )
        return updated

    def range_for_token(self, token: int) -> TokenRangeState:
        for state in self.ranges.values():
            if state.start <= token < state.end:
                return state
        raise KeyError(f"token {token} is not owned by any range")

    def placement_for_token(self, token: int) -> PlacementView:
        range_state = self.range_for_token(token)
        nodes = tuple(self.nodes.require(node_id) for node_id in range_state.placements)
        return PlacementView(key="", token=token, range=range_state, nodes=nodes)

    def placement_for_key(self, key: str) -> PlacementView:
        token = token_for_key(key)
        view = self.placement_for_token(token)
        return PlacementView(key=key, token=token, range=view.range, nodes=view.nodes)

    def binding_for_slot(self, key: str, slot: int) -> TopologyBinding:
        view = self.placement_for_key(key)
        if slot < 0 or slot >= len(view.nodes):
            raise IndexError(f"replica slot {slot} does not exist for key {key}")
        node = view.nodes[slot]
        return TopologyBinding(
            topology_version=self.version,
            range_id=view.range.range_id,
            range_epoch=view.range.epoch,
            start=view.range.start,
            end=view.range.end,
            target_node=node.node_id,
            target_generation=node.generation,
            slot=slot,
        )

    def binding_for_target(self, key: str, target_node: str) -> TopologyBinding:
        view = self.placement_for_key(key)
        for slot, node in enumerate(view.nodes):
            if node.node_id == target_node:
                return self.binding_for_slot(key, slot)
        raise KeyError(f"node {target_node} is not a current replica for key {key}")

    def current_owner_node(self, key: str) -> str:
        return self.placement_for_key(key).range.placements[0]

    def is_current_binding(self, binding: TopologyBinding, *, require_up: bool = False) -> bool:
        range_state = self.ranges.get(binding.range_id)
        if range_state is None or binding.slot >= len(range_state.placements):
            return False
        node_id = range_state.placements[binding.slot]
        node = self.nodes.get(node_id)
        if node is None:
            return False
        current = TopologyBinding(
            topology_version=self.version,
            range_id=range_state.range_id,
            range_epoch=range_state.epoch,
            start=range_state.start,
            end=range_state.end,
            target_node=node.node_id,
            target_generation=node.generation,
            slot=binding.slot,
        )
        if current != binding:
            return False
        if require_up and self.nodes.require(binding.target_node).status != "UP":
            return False
        return True

    def watermarks(self) -> Dict[str, Dict[str, Any]]:
        return {
            "nodes": self.nodes.watermark().to_dict(),
            "ranges": self.ranges.watermark().to_dict(),
            "changes": self.changes.watermark().to_dict(),
        }

    def snapshot(self) -> Dict[str, Any]:
        return {
            "version": self.version,
            "nodes": [node.to_dict() for node in self.nodes.values()],
            "ranges": [state.to_dict() for state in self.ranges.values()],
            "change_count": self.change_seq,
        }


TokenRing = Topology

