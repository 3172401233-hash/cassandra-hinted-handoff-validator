"""Generation-scoped repair ranges and consistent partition repair frames."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from .bounded import BoundedRegistry, MemoryLimits, Watermark
from .models import ColumnState, RepairStatus, TopologyBinding, canonical_json, sha256_text
from .storage import Replica
from .topology import Topology


class RepairValidationError(ValueError):
    """Raised when a repair frame is not bound to the current generation."""


@dataclass(frozen=True)
class RepairRange:
    task_binding_key: str
    range_id: str
    start: int
    end: int
    ring_revision: int
    range_epoch: int
    target_node: str
    target_generation: int
    target_slot: int
    source_nodes: Tuple[str, ...]
    created_seq: int

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 128


@dataclass
class RepairTask:
    task_id: str
    range: RepairRange
    repair_epoch: int
    status: RepairStatus = RepairStatus.PENDING
    frames_received: int = 0
    frames_applied: int = 0
    columns_applied: int = 0
    rejected_frames: int = 0
    coalesced_requests: int = 0
    last_error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "repair_epoch": self.repair_epoch,
            "status": self.status.value,
            "frames_received": self.frames_received,
            "frames_applied": self.frames_applied,
            "columns_applied": self.columns_applied,
            "rejected_frames": self.rejected_frames,
            "coalesced_requests": self.coalesced_requests,
            "last_error": self.last_error,
            "range": self.range.to_dict(),
        }

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 128


@dataclass(frozen=True)
class RepairFrame:
    task_id: str
    frame_id: str
    repair_epoch: int
    range_id: str
    ring_revision: int
    range_epoch: int
    partition_key: str
    token: int
    snapshot_epoch: int
    columns: Tuple[ColumnState, ...] = field(default_factory=tuple)
    checksum: str = ""

    def with_checksum(self) -> "RepairFrame":
        return dataclasses.replace(self, checksum=compute_frame_checksum(self.columns))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "frame_id": self.frame_id,
            "repair_epoch": self.repair_epoch,
            "range_id": self.range_id,
            "ring_revision": self.ring_revision,
            "range_epoch": self.range_epoch,
            "partition_key": self.partition_key,
            "token": self.token,
            "snapshot_epoch": self.snapshot_epoch,
            "columns": [column.to_dict() for column in self.columns],
            "checksum": self.checksum,
        }

    @property
    def memory_bytes(self) -> int:
        return len(canonical_json(self.to_dict()).encode("utf-8")) + 96


@dataclass(frozen=True)
class RepairFrameResult:
    frame_id: str
    ok: bool
    state: str
    reason: str = ""
    applied_columns: Tuple[str, ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "ok": self.ok,
            "state": self.state,
            "reason": self.reason,
            "applied_columns": list(self.applied_columns),
        }


def compute_frame_checksum(columns: Sequence[ColumnState]) -> str:
    payload = [
        {
            "key": column.key,
            "column": column.column,
            "write_id": column.write_id,
            "timestamp": column.timestamp,
            "operation": column.operation.value,
            "value": column.value,
            "snapshot_epoch": column.snapshot_epoch,
        }
        for column in sorted(columns, key=lambda item: (item.column, item.write_id))
    ]
    return sha256_text(canonical_json(payload))


class RepairManager:
    def __init__(self, limits: Optional[MemoryLimits] = None):
        self.limits = limits or MemoryLimits()
        self.tasks = BoundedRegistry[RepairTask](
            "pending_repair_ranges",
            self.limits.max_repair_ranges,
            self.limits.max_repair_bytes,
        )
        self.next_task_seq = 0
        self.next_repair_epoch = 0
        self.total_rejected_frames = 0
        self.total_frames_applied = 0

    def add_range(
        self,
        topology: Topology,
        range_id: str,
        target_node: Optional[str] = None,
        source_nodes: Optional[Sequence[str]] = None,
    ) -> RepairTask:
        range_state = topology.ranges.require(range_id)
        if target_node is None:
            target_slot = 0
            target_node = range_state.placements[0]
        else:
            target_slot = range_state.placements.index(target_node)
        target_info = topology.nodes.require(target_node)
        if source_nodes is None:
            source_nodes = tuple(node_id for node_id in range_state.placements if node_id != target_node)
            if not source_nodes:
                source_nodes = tuple(range_state.placements)

        binding_key = "|".join(
            (
                range_id,
                str(topology.version),
                str(range_state.epoch),
                target_node,
                str(target_info.generation),
            )
        )
        for task in self.tasks.values():
            if task.status in (RepairStatus.PENDING, RepairStatus.RUNNING) and task.range.task_binding_key == binding_key:
                task.coalesced_requests += 1
                return task
            if (
                task.status in (RepairStatus.PENDING, RepairStatus.RUNNING)
                and task.range.range_id == range_id
                and task.range.target_node == target_node
                and task.range.task_binding_key != binding_key
            ):
                task.status = RepairStatus.SUPERSEDED
                task.last_error = "range ownership or node generation changed"

        self.next_task_seq += 1
        self.next_repair_epoch += 1
        repair_range = RepairRange(
            task_binding_key=binding_key,
            range_id=range_id,
            start=range_state.start,
            end=range_state.end,
            ring_revision=topology.version,
            range_epoch=range_state.epoch,
            target_node=target_node,
            target_generation=target_info.generation,
            target_slot=target_slot,
            source_nodes=tuple(source_nodes),
            created_seq=self.next_task_seq,
        )
        task = RepairTask(
            task_id=f"repair-task-{self.next_task_seq:04d}",
            range=repair_range,
            repair_epoch=self.next_repair_epoch,
        )
        self.tasks.put(task.task_id, task)
        return task

    def get_task(self, task_id: str) -> Optional[RepairTask]:
        return self.tasks.get(task_id)

    def pending_tasks(self) -> List[RepairTask]:
        return sorted(
            (task for task in self.tasks.values() if task.status in (RepairStatus.PENDING, RepairStatus.RUNNING)),
            key=lambda task: task.range.created_seq,
        )

    def validate_frame(self, frame: RepairFrame) -> RepairTask:
        task = self.tasks.get(frame.task_id)
        if task is None:
            raise RepairValidationError(f"unknown repair task {frame.task_id}")
        if task.status not in (RepairStatus.PENDING, RepairStatus.RUNNING):
            raise RepairValidationError(f"repair task {frame.task_id} is {task.status.value}")
        repair_range = task.range
        checks = (
            (frame.repair_epoch, task.repair_epoch, "repair_epoch"),
            (frame.range_id, repair_range.range_id, "range_id"),
            (frame.ring_revision, repair_range.ring_revision, "ring_revision"),
            (frame.range_epoch, repair_range.range_epoch, "range_epoch"),
        )
        for actual, expected, name in checks:
            if actual != expected:
                raise RepairValidationError(f"frame {name}={actual} does not match task {expected}")
        if not repair_range.start <= frame.token < repair_range.end:
            raise RepairValidationError(f"partition token {frame.token} outside repair range")
        expected_checksum = compute_frame_checksum(frame.columns)
        if frame.checksum != expected_checksum:
            raise RepairValidationError("repair frame checksum mismatch")
        snapshot_epochs = {column.snapshot_epoch for column in frame.columns}
        if snapshot_epochs != {frame.snapshot_epoch}:
            raise RepairValidationError(
                f"mixed snapshot generations in partition {frame.partition_key}: "
                f"{sorted(snapshot_epochs)} != {frame.snapshot_epoch}"
            )
        if frame.snapshot_epoch != repair_range.ring_revision:
            raise RepairValidationError(
                f"frame snapshot generation {frame.snapshot_epoch} does not match "
                f"ring revision {repair_range.ring_revision}"
            )
        return task

    def submit_frame(self, frame: RepairFrame, target: Replica) -> RepairFrameResult:
        try:
            task = self.validate_frame(frame)
        except RepairValidationError as exc:
            self.total_rejected_frames += 1
            task = self.tasks.get(frame.task_id)
            if task is not None:
                task.rejected_frames += 1
                task.last_error = str(exc)
            return RepairFrameResult(frame.frame_id, False, "REJECTED", str(exc))

        task.status = RepairStatus.RUNNING
        binding = TopologyBinding(
            topology_version=task.range.ring_revision,
            range_id=task.range.range_id,
            range_epoch=task.range.range_epoch,
            start=task.range.start,
            end=task.range.end,
            target_node=task.range.target_node,
            target_generation=task.range.target_generation,
            slot=task.range.target_slot,
        )
        outcome = target.apply_repair_columns(frame.partition_key, frame.columns, binding)
        task.frames_received += 1
        if outcome.state.value in ("APPLIED", "DUPLICATE"):
            task.frames_applied += 1
            task.columns_applied += len(frame.columns)
            self.total_frames_applied += 1
            return RepairFrameResult(frame.frame_id, True, outcome.state.value, outcome.reason, outcome.applied_columns)
        task.last_error = outcome.reason or outcome.state.value
        return RepairFrameResult(frame.frame_id, False, outcome.state.value, outcome.reason)

    def build_frame(
        self,
        task: RepairTask,
        source: Replica,
        partition_key: str,
        token_of: Callable[[str], int],
    ) -> RepairFrame:
        read = source.read(partition_key)
        if not read.exists:
            raise KeyError(f"source replica {source.node_id} has no partition {partition_key}")
        columns = list(read.columns.values())
        if read.tombstone is not None:
            columns.append(read.tombstone)
        snapshot_epoch = task.range.ring_revision
        consistent_columns = tuple(
            dataclasses.replace(column, snapshot_epoch=snapshot_epoch) for column in columns
        )
        frame = RepairFrame(
            task_id=task.task_id,
            frame_id=f"{task.task_id}-frame-{partition_key}",
            repair_epoch=task.repair_epoch,
            range_id=task.range.range_id,
            ring_revision=task.range.ring_revision,
            range_epoch=task.range.range_epoch,
            partition_key=partition_key,
            token=token_of(partition_key),
            snapshot_epoch=snapshot_epoch,
            columns=consistent_columns,
        )
        return frame.with_checksum()

    def build_range_frames(
        self,
        task: RepairTask,
        source: Replica,
        token_of: Callable[[str], int],
    ) -> List[RepairFrame]:
        keys = source.keys_in_token_range(task.range.start, task.range.end, token_of)
        return [self.build_frame(task, source, key, token_of) for key in keys]

    def run_task(
        self,
        task: RepairTask,
        source: Replica,
        target: Replica,
        token_of: Callable[[str], int],
        max_frames: Optional[int] = None,
    ) -> List[RepairFrameResult]:
        frames = self.build_range_frames(task, source, token_of)
        if max_frames is not None:
            frames = frames[:max_frames]
        results = [self.submit_frame(frame, target) for frame in frames]
        if all(result.ok for result in results) and task.status is RepairStatus.RUNNING:
            task.status = RepairStatus.COMPLETED
        return results

    def status_counts(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for task in self.tasks.values():
            counts[task.status.value] = counts.get(task.status.value, 0) + 1
        return counts

    def watermark(self) -> Watermark:
        return self.tasks.watermark()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tasks": [task.to_dict() for task in sorted(self.tasks.values(), key=lambda item: item.range.created_seq)],
            "status_counts": self.status_counts(),
            "total_rejected_frames": self.total_rejected_frames,
            "total_frames_applied": self.total_frames_applied,
            "watermark": self.watermark().to_dict(),
        }
