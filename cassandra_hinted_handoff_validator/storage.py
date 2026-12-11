"""Replica-local partition storage with LWW/tombstone reconciliation and idempotency."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple

from .bounded import ENTRY_OVERHEAD_BYTES, byte_size
from .models import (
    PARTITION_TOMBSTONE_COLUMN,
    ApplyOutcome,
    ApplyState,
    ColumnState,
    Mutation,
    Operation,
    TopologyBinding,
    canonical_json,
)


@dataclass
class LedgerRecord:
    write_id: str
    fingerprint: str
    outcome: ApplyState
    node_generation: int
    applied_seq: int

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.__dict__).encode("utf-8")) + 64


class IdempotencyLedger:
    """Bounded write-id ledger with LRU eviction.

    Eviction only bounds memory; timestamp/tombstone version checks remain the
    durable correctness boundary for older replays.
    """

    def __init__(self, max_entries: int = 65_536, max_bytes: int = 16 * 1024 * 1024):
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._records: "OrderedDict[str, LedgerRecord]" = OrderedDict()
        self._costs: Dict[str, int] = {}
        self._bytes = 0
        self.evictions = 0
        self.seq = 0

    def get(self, write_id: str) -> Optional[LedgerRecord]:
        record = self._records.get(write_id)
        if record is not None:
            self._records.move_to_end(write_id)
        return record

    def record(self, write_id: str, fingerprint: str, outcome: ApplyState, node_generation: int) -> LedgerRecord:
        self.seq += 1
        item = LedgerRecord(write_id, fingerprint, outcome, node_generation, self.seq)
        cost = item.memory_bytes + ENTRY_OVERHEAD_BYTES
        if write_id in self._records:
            self._bytes -= self._costs.pop(write_id)
            self._records.pop(write_id)
        self._records[write_id] = item
        self._costs[write_id] = cost
        self._bytes += cost
        self._records.move_to_end(write_id)
        while len(self._records) > self.max_entries or self._bytes > self.max_bytes:
            old_id, _ = self._records.popitem(last=False)
            self._bytes -= self._costs.pop(old_id)
            self.evictions += 1
        return item

    def __len__(self) -> int:
        return len(self._records)

    def watermark(self) -> Dict[str, Any]:
        return {
            "name": "applied_write_ledger",
            "items": len(self._records),
            "max_items": self.max_entries,
            "bytes": self._bytes,
            "max_bytes": self.max_bytes,
            "evictions": self.evictions,
            "high_water_items": max(self.max_entries, len(self._records)),
        }


@dataclass
class Partition:
    key: str
    columns: Dict[str, ColumnState] = field(default_factory=dict)
    tombstone: Optional[ColumnState] = None

    def memory_bytes(self) -> int:
        return byte_size(self.to_dict()) + 128

    def to_dict(self) -> Dict[str, Any]:
        return {
            "key": self.key,
            "columns": {name: column.to_dict() for name, column in self.columns.items()},
            "tombstone": self.tombstone.to_dict() if self.tombstone else None,
        }


@dataclass
class ReadResult:
    key: str
    exists: bool
    deleted: bool
    columns: Dict[str, ColumnState]
    tombstone: Optional[ColumnState]

    @property
    def value(self) -> Any:
        column = self.columns.get("value")
        return None if column is None else column.value

    def as_dict(self) -> Dict[str, Any]:
        return {
            "key": self.key,
            "exists": self.exists,
            "deleted": self.deleted,
            "value": self.value,
            "columns": {name: column.value for name, column in self.columns.items()},
            "tombstone": self.tombstone.to_dict() if self.tombstone else None,
        }


class Replica:
    """One in-process Cassandra replica.

    ``generation`` is the replica incarnation/fencing generation. The same
    logical node can restart with a larger generation while retaining its
    partition store and idempotency history.
    """

    def __init__(self, node_id: str, generation: int = 1,
                 max_partitions: int = 100_000, max_columns_per_partition: int = 256,
                 ledger_max_entries: int = 65_536, ledger_max_bytes: int = 16 * 1024 * 1024):
        self.node_id = node_id
        self.generation = generation
        self.max_partitions = max_partitions
        self.max_columns_per_partition = max_columns_per_partition
        self.partitions: Dict[str, Partition] = {}
        self.ledger = IdempotencyLedger(ledger_max_entries, ledger_max_bytes)
        self.application_counts: Dict[str, int] = {}
        self.duplicate_count = 0
        self.stale_count = 0
        self.rejected_binding_count = 0

    def set_generation(self, generation: int) -> None:
        self.generation = generation

    def partition(self, key: str, create: bool = True) -> Optional[Partition]:
        current = self.partitions.get(key)
        if current is not None or not create:
            return current
        if len(self.partitions) >= self.max_partitions:
            raise CapacityExceededReplica(
                f"replica {self.node_id} partition cap {self.max_partitions} reached"
            )
        current = Partition(key=key)
        self.partitions[key] = current
        return current

    def seed_column(self, key: str, column: str, write_id: str, timestamp: int,
                     value: Any, operation: Operation = Operation.PUT,
                     topology_version: int = 0, range_epoch: int = 0,
                     node_generation: Optional[int] = None, snapshot_epoch: int = 0) -> ColumnState:
        partition = self.partition(key)
        state = ColumnState(
            key=key,
            column=column,
            write_id=write_id,
            timestamp=timestamp,
            value=value,
            operation=operation,
            topology_version=topology_version,
            range_epoch=range_epoch,
            node_generation=self.generation if node_generation is None else node_generation,
            snapshot_epoch=snapshot_epoch or topology_version,
        )
        if operation is Operation.DELETE or column == PARTITION_TOMBSTONE_COLUMN:
            partition.tombstone = state
            partition.columns.clear()
        else:
            if len(partition.columns) >= self.max_columns_per_partition and column not in partition.columns:
                raise CapacityExceededReplica(
                    f"partition {key} column cap {self.max_columns_per_partition} reached"
                )
            partition.columns[column] = state
        self.ledger.record(write_id, "seed:" + write_id, ApplyState.APPLIED, self.generation)
        self.application_counts[write_id] = self.application_counts.get(write_id, 0) + 1
        return state

    def apply_mutation(self, mutation: Mutation, binding: Optional[TopologyBinding] = None) -> ApplyOutcome:
        if binding is not None:
            if binding.target_node != self.node_id or binding.target_generation != self.generation:
                self.rejected_binding_count += 1
                outcome = ApplyOutcome(
                    ApplyState.BINDING_REJECTED,
                    mutation.write_id,
                    mutation.key,
                    reason=(
                        f"binding targets {binding.target_node}@gen{binding.target_generation}; "
                        f"this replica is {self.node_id}@gen{self.generation}"
                    ),
                )
                self.ledger.record(mutation.write_id, mutation.fingerprint(), outcome.state, self.generation)
                return outcome

        existing = self.ledger.get(mutation.write_id)
        if existing is not None:
            if existing.fingerprint != mutation.fingerprint() and not existing.fingerprint.startswith("seed:"):
                outcome = ApplyOutcome(
                    ApplyState.IDEMPOTENCY_CONFLICT,
                    mutation.write_id,
                    mutation.key,
                    reason="same write_id was used with a different payload",
                )
                return outcome
            self.duplicate_count += 1
            return ApplyOutcome(
                ApplyState.DUPLICATE,
                mutation.write_id,
                mutation.key,
                reason=f"write already processed as {existing.outcome.value}",
            )

        partition = self.partition(mutation.key)
        if partition is None:
            return ApplyOutcome(ApplyState.CAPACITY_EXCEEDED, mutation.write_id, mutation.key)
        topology_version = binding.topology_version if binding else 0
        range_epoch = binding.range_epoch if binding else 0

        if mutation.operation is Operation.DELETE:
            tombstone = ColumnState(
                key=mutation.key,
                column=PARTITION_TOMBSTONE_COLUMN,
                write_id=mutation.write_id,
                timestamp=mutation.timestamp,
                value=None,
                operation=Operation.DELETE,
                topology_version=topology_version,
                range_epoch=range_epoch,
                node_generation=self.generation,
                snapshot_epoch=topology_version,
            )
            latest_column = max(partition.columns.values(), key=lambda column: column.version_key(), default=None)
            if partition.tombstone is not None and tombstone.version_key() < partition.tombstone.version_key():
                self.stale_count += 1
                outcome = ApplyOutcome(
                    ApplyState.STALE_TOMBSTONE,
                    mutation.write_id,
                    mutation.key,
                    reason="delete timestamp is older than existing tombstone",
                )
                self.ledger.record(mutation.write_id, mutation.fingerprint(), outcome.state, self.generation)
                return outcome
            if latest_column is not None and tombstone.version_key() < latest_column.version_key():
                self.stale_count += 1
                outcome = ApplyOutcome(
                    ApplyState.STALE_TOMBSTONE,
                    mutation.write_id,
                    mutation.key,
                    reason="delete timestamp is older than a newer column write",
                )
                self.ledger.record(mutation.write_id, mutation.fingerprint(), outcome.state, self.generation)
                return outcome
            partition.tombstone = tombstone
            partition.columns.clear()
            self._record_success(mutation)
            return ApplyOutcome(ApplyState.APPLIED, mutation.write_id, mutation.key, (PARTITION_TOMBSTONE_COLUMN,))

        if partition.tombstone is not None and mutation.version_key() < partition.tombstone.version_key():
            self.stale_count += 1
            outcome = ApplyOutcome(
                ApplyState.STALE_TOMBSTONE,
                mutation.write_id,
                mutation.key,
                reason="put timestamp is older than partition tombstone",
            )
            self.ledger.record(mutation.write_id, mutation.fingerprint(), outcome.state, self.generation)
            return outcome
        if partition.tombstone is not None and mutation.version_key() >= partition.tombstone.version_key():
            partition.tombstone = None

        applied: List[str] = []
        for column, value in mutation.columns.items():
            if column not in partition.columns and len(partition.columns) >= self.max_columns_per_partition:
                return ApplyOutcome(
                    ApplyState.CAPACITY_EXCEEDED,
                    mutation.write_id,
                    mutation.key,
                    reason=f"column cap {self.max_columns_per_partition} reached",
                )
            incoming = ColumnState(
                key=mutation.key,
                column=column,
                write_id=mutation.write_id,
                timestamp=mutation.timestamp,
                value=value,
                operation=Operation.PUT,
                topology_version=topology_version,
                range_epoch=range_epoch,
                node_generation=self.generation,
                snapshot_epoch=topology_version,
            )
            current = partition.columns.get(column)
            if current is not None and incoming.version_key() < current.version_key():
                self.stale_count += 1
                continue
            partition.columns[column] = incoming
            applied.append(column)

        self._record_success(mutation)
        return ApplyOutcome(ApplyState.APPLIED, mutation.write_id, mutation.key, tuple(applied))

    def _record_success(self, mutation: Mutation) -> None:
        self.ledger.record(mutation.write_id, mutation.fingerprint(), ApplyState.APPLIED, self.generation)
        self.application_counts[mutation.write_id] = self.application_counts.get(mutation.write_id, 0) + 1

    def apply_repair_columns(self, key: str, columns: Iterable[ColumnState],
                             binding: Optional[TopologyBinding] = None) -> ApplyOutcome:
        """Apply one validated consistent repair frame.

        Columns sharing a write id are grouped back into one mutation so a
        multi-column write is atomic in the idempotency ledger.
        """
        columns = tuple(columns)
        grouped: Dict[str, List[ColumnState]] = {}
        tombstones: List[ColumnState] = []
        for column in columns:
            if column.operation is Operation.DELETE or column.column == PARTITION_TOMBSTONE_COLUMN:
                tombstones.append(column)
            else:
                grouped.setdefault(column.write_id, []).append(column)

        applied_columns: List[str] = []
        latest_tombstone: Optional[ColumnState] = None
        for tombstone in tombstones:
            if latest_tombstone is None or tombstone.version_key() > latest_tombstone.version_key():
                latest_tombstone = tombstone
        if latest_tombstone is not None:
            mutation = Mutation(
                write_id=latest_tombstone.write_id,
                key=key,
                operation=Operation.DELETE,
                timestamp=latest_tombstone.timestamp,
            )
            outcome = self.apply_mutation(mutation, binding)
            if outcome.state is ApplyState.APPLIED:
                applied_columns.append(PARTITION_TOMBSTONE_COLUMN)
            elif outcome.state not in (ApplyState.DUPLICATE, ApplyState.STALE_TOMBSTONE):
                return outcome

        for write_id, group in grouped.items():
            first = group[0]
            mutation = Mutation(
                write_id=write_id,
                key=key,
                operation=Operation.PUT,
                timestamp=first.timestamp,
                columns={column.column: column.value for column in group},
            )
            outcome = self.apply_mutation(mutation, binding)
            if outcome.state is ApplyState.APPLIED:
                applied_columns.extend(outcome.applied_columns)
            elif outcome.state in (ApplyState.DUPLICATE, ApplyState.STALE_TOMBSTONE):
                continue
            else:
                return outcome
        return ApplyOutcome(ApplyState.APPLIED, "repair-frame", key, tuple(applied_columns))

    def read(self, key: str) -> ReadResult:
        partition = self.partitions.get(key)
        if partition is None:
            return ReadResult(key, False, False, {}, None)
        latest_column = max(partition.columns.values(), key=lambda column: column.version_key(), default=None)
        if partition.tombstone is not None and (
            latest_column is None or partition.tombstone.version_key() >= latest_column.version_key()
        ):
            return ReadResult(key, True, True, {}, partition.tombstone)
        return ReadResult(key, True, False, dict(partition.columns), partition.tombstone)

    def keys_in_token_range(self, start: int, end: int, token_of) -> List[str]:
        return sorted(key for key in self.partitions if start <= token_of(key) < end)

    def application_count(self, write_id: str) -> int:
        return self.application_counts.get(write_id, 0)

    def memory_watermark(self) -> Dict[str, Any]:
        partition_bytes = sum(partition.memory_bytes() for partition in self.partitions.values())
        return {
            "name": f"replica:{self.node_id}",
            "partitions": len(self.partitions),
            "max_partitions": self.max_partitions,
            "partition_bytes_estimate": partition_bytes,
            "ledger": self.ledger.watermark(),
            "duplicate_count": self.duplicate_count,
            "stale_count": self.stale_count,
            "rejected_binding_count": self.rejected_binding_count,
        }


class CapacityExceededReplica(RuntimeError):
    """Raised when replica-local partition/column hard cap is reached."""
