"""Immutable protocol messages and mutable lifecycle records."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, Optional, Tuple


class Operation(str, Enum):
    PUT = "PUT"
    DELETE = "DELETE"


class HintStatus(str, Enum):
    PENDING = "PENDING"
    DISPATCHED = "DISPATCHED"
    APPLIED = "APPLIED"
    DUPLICATE = "DUPLICATE"
    FENCED = "FENCED"
    REROUTE_QUEUED = "REROUTE_QUEUED"
    REROUTED_APPLIED = "REROUTED_APPLIED"
    REROUTED_DUPLICATE = "REROUTED_DUPLICATE"
    STALE_VERSION = "STALE_VERSION"
    QUARANTINED = "QUARANTINED"
    DELIVERY_FAILED = "DELIVERY_FAILED"


class ReplayState(str, Enum):
    QUEUED = "QUEUED"
    APPLIED = "APPLIED"
    DUPLICATE = "DUPLICATE"
    STALE_VERSION = "STALE_VERSION"
    REQUEUED = "REQUEUED"
    QUARANTINED = "QUARANTINED"


class RepairStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    SUPERSEDED = "SUPERSEDED"
    REJECTED = "REJECTED"


class ApplyState(str, Enum):
    APPLIED = "APPLIED"
    DUPLICATE = "DUPLICATE"
    STALE_VERSION = "STALE_VERSION"
    STALE_TOMBSTONE = "STALE_TOMBSTONE"
    BINDING_REJECTED = "BINDING_REJECTED"
    IDEMPOTENCY_CONFLICT = "IDEMPOTENCY_CONFLICT"
    CAPACITY_EXCEEDED = "CAPACITY_EXCEEDED"


PARTITION_TOMBSTONE_COLUMN = "__partition_tombstone__"


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class Mutation:
    """Logical client write.

    The write identity and version are stable across client retries and hint
    reroutes. Delivery topology is carried separately in ``TopologyBinding``.
    """

    write_id: str
    key: str
    operation: Operation
    timestamp: int
    columns: Dict[str, Any] = field(default_factory=dict)
    value: Any = None
    origin_coordinator: str = "coord-1"

    def __post_init__(self) -> None:
        if not str(self.write_id):
            raise ValueError("write_id is required")
        if not str(self.key):
            raise ValueError("key is required")
        if not isinstance(self.timestamp, int) or self.timestamp < 0:
            raise ValueError("timestamp must be a non-negative integer")
        operation = Operation(self.operation)
        object.__setattr__(self, "operation", operation)
        columns = dict(self.columns)
        if operation is Operation.PUT and not columns and self.value is not None:
            columns["value"] = self.value
        if operation is Operation.DELETE:
            columns = {}
        object.__setattr__(self, "columns", columns)

    def version_key(self) -> Tuple[int, str]:
        return self.timestamp, self.write_id

    def fingerprint(self) -> str:
        payload = {
            "write_id": self.write_id,
            "key": self.key,
            "operation": self.operation.value,
            "timestamp": self.timestamp,
            "columns": self.columns,
            "origin_coordinator": self.origin_coordinator,
        }
        return sha256_text(canonical_json(payload))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "write_id": self.write_id,
            "key": self.key,
            "operation": self.operation.value,
            "timestamp": self.timestamp,
            "columns": self.columns,
            "value": self.value,
            "origin_coordinator": self.origin_coordinator,
            "fingerprint": self.fingerprint(),
        }

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 128


@dataclass(frozen=True)
class TopologyBinding:
    """Fenced ownership/generation envelope for one replica delivery."""

    topology_version: int
    range_id: str
    range_epoch: int
    start: int
    end: int
    target_node: str
    target_generation: int
    slot: int

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 96

    def fence_key(self) -> Tuple[int, str, int, str, int]:
        return (
            self.topology_version,
            self.range_id,
            self.range_epoch,
            self.target_node,
            self.target_generation,
        )


@dataclass
class Hint:
    hint_id: str
    mutation: Mutation
    binding: TopologyBinding
    created_seq: int
    created_at_ms: int = 0
    attempts: int = 0
    status: HintStatus = HintStatus.PENDING
    last_reason: Optional[str] = None
    resolution: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "hint_id": self.hint_id,
            "created_seq": self.created_seq,
            "created_at_ms": self.created_at_ms,
            "attempts": self.attempts,
            "status": self.status.value,
            "last_reason": self.last_reason,
            "resolution": self.resolution,
            "mutation": self.mutation.to_dict(),
            "binding": self.binding.to_dict(),
        }

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 128


@dataclass
class ReplayEnvelope:
    replay_id: str
    hint_id: str
    mutation: Mutation
    binding: TopologyBinding
    reason: str
    enqueued_seq: int
    coalesce_key: str
    attempts: int = 0
    state: ReplayState = ReplayState.QUEUED

    def to_dict(self) -> Dict[str, Any]:
        return {
            "replay_id": self.replay_id,
            "hint_id": self.hint_id,
            "reason": self.reason,
            "enqueued_seq": self.enqueued_seq,
            "attempts": self.attempts,
            "state": self.state.value,
            "mutation": self.mutation.to_dict(),
            "binding": self.binding.to_dict(),
        }

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 128


@dataclass(frozen=True)
class ColumnState:
    key: str
    column: str
    write_id: str
    timestamp: int
    value: Any
    operation: Operation = Operation.PUT
    topology_version: int = 0
    range_epoch: int = 0
    node_generation: int = 0
    snapshot_epoch: int = 0

    def version_key(self) -> Tuple[int, str]:
        return self.timestamp, self.write_id

    def to_dict(self) -> Dict[str, Any]:
        data = dict(self.__dict__)
        data["operation"] = self.operation.value
        return data

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 64


@dataclass(frozen=True)
class ApplyOutcome:
    state: ApplyState
    write_id: str
    key: str
    applied_columns: Tuple[str, ...] = ()
    reason: str = ""

    @property
    def accepted(self) -> bool:
        return self.state is ApplyState.APPLIED

    def to_dict(self) -> Dict[str, Any]:
        return {
            "state": self.state.value,
            "write_id": self.write_id,
            "key": self.key,
            "applied_columns": list(self.applied_columns),
            "reason": self.reason,
            "accepted": self.accepted,
        }


@dataclass
class WriteResult:
    write_id: str
    key: str
    mutation: Mutation
    acknowledged: bool
    acks: Tuple[str, ...] = ()
    duplicates: Tuple[str, ...] = ()
    hints: Tuple[Hint, ...] = ()
    failures: Tuple[str, ...] = ()
    binding: Optional[TopologyBinding] = None
    delivery_outcomes: Tuple[ApplyOutcome, ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "write_id": self.write_id,
            "key": self.key,
            "acknowledged": self.acknowledged,
            "acks": list(self.acks),
            "duplicates": list(self.duplicates),
            "hints": [hint.hint_id for hint in self.hints],
            "failures": list(self.failures),
            "binding": self.binding.to_dict() if self.binding else None,
            "mutation": self.mutation.to_dict(),
        }
