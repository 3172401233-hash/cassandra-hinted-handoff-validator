"""Deliberately unsafe reference model that reproduces the reported incidents.

This module is a negative control only. It intentionally lacks generation
fencing, write-id idempotency, timestamp reconciliation and repair-frame
epoch validation. The safe implementation in :mod:`coordinator` must pass
the same scenario.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Dict, List, Tuple

from .models import Mutation, Operation, TopologyBinding


@dataclass
class LegacyReplica:
    node_id: str
    generation: int = 1
    store: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    executions: Counter = field(default_factory=Counter)

    def apply(self, mutation: Mutation) -> None:
        self.executions[mutation.write_id] += 1
        row = self.store.setdefault(mutation.key, {})
        if mutation.operation is Operation.DELETE:
            row.clear()
            row["__deleted__"] = True
        else:
            row.pop("__deleted__", None)
            row.update(mutation.columns)

    def is_deleted(self, key: str) -> bool:
        return bool(self.store.get(key, {}).get("__deleted__"))


@dataclass
class LegacyNegativeReport:
    reproduced: bool
    duplicate_executions: Dict[str, int]
    resurrected_keys: List[str]
    silent_dropped_hints: List[str]
    mixed_partitions: List[Dict[str, Any]]
    details: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "reproduced": self.reproduced,
            "duplicate_executions": dict(self.duplicate_executions),
            "resurrected_keys": self.resurrected_keys,
            "silent_dropped_hints": self.silent_dropped_hints,
            "mixed_partitions": self.mixed_partitions,
            "details": self.details,
        }


def run_legacy_negative_control() -> LegacyNegativeReport:
    """Reproduce all four failure classes with the naive protocol."""

    old_update = Mutation(
        write_id="legacy-old-update",
        key="k-delete",
        operation=Operation.PUT,
        timestamp=100,
        columns={"value": "old-value"},
    )
    delete = Mutation(
        write_id="legacy-delete",
        key="k-delete",
        operation=Operation.DELETE,
        timestamp=200,
    )
    delete_replay_target = LegacyReplica("n-c-old", generation=2)
    # The delayed old update hint is replayed after the delete hint.
    delete_replay_target.apply(delete)
    delete_replay_target.apply(old_update)
    resurrected = [key for key in ("k-delete",) if not delete_replay_target.is_deleted(key)]

    retry_write = Mutation(
        write_id="legacy-retry-1",
        key="k-retry",
        operation=Operation.PUT,
        timestamp=100,
        columns={"value": "retry-value"},
    )
    new_owner = LegacyReplica("n-new", generation=1)
    new_owner.apply(retry_write)  # client retry reaches the new owner first
    new_owner.apply(retry_write)  # late old-owner hint is blindly delivered again
    duplicate_executions = {
        write_id: count for write_id, count in new_owner.executions.items() if count > 1
    }

    stale_hint_binding = TopologyBinding(
        topology_version=1,
        range_id="R2",
        range_epoch=1,
        start=3_333_333,
        end=6_666_666,
        target_node="n-c",
        target_generation=1,
        slot=0,
    )
    generation_changed_target = LegacyReplica("n-c", generation=2)
    silent_dropped: List[str] = []
    hint_id = "legacy-hint-generation"
    if stale_hint_binding.target_generation != generation_changed_target.generation:
        # The reported bug: mismatch is checked and the hint is discarded
        # without any ledger event or reroute/repair tracking.
        silent_dropped.append(hint_id)

    repair_target = LegacyReplica("n-c-repair", generation=2)
    spliced_columns: Dict[str, Tuple[Any, int, int]] = {
        "name": ("old-name-from-generation-1", 1, 1),
        "city": ("new-city-from-generation-2", 2, 3),
    }
    for column, (value, _origin_generation, snapshot_epoch) in spliced_columns.items():
        repair_target.store.setdefault("k-repair", {})[column] = value
    mixed_partitions = [
        {
            "key": "k-repair",
            "columns": {
                column: {"value": value, "snapshot_epoch": snapshot_epoch}
                for column, (value, _gen, snapshot_epoch) in spliced_columns.items()
            },
            "reason": "columns from different repair/snapshot generations concatenated",
        }
    ]

    reproduced = bool(
        duplicate_executions
        and resurrected
        and silent_dropped
        and mixed_partitions
    )
    return LegacyNegativeReport(
        reproduced=reproduced,
        duplicate_executions=duplicate_executions,
        resurrected_keys=resurrected,
        silent_dropped_hints=silent_dropped,
        mixed_partitions=mixed_partitions,
        details={
            "delete_target_final_store": delete_replay_target.store,
            "new_owner_execution_counts": dict(new_owner.executions),
            "generation_drop_has_trace": False,
        },
    )
