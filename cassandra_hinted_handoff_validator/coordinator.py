"""Coordinator write path and generation-fenced hinted-handoff recovery."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .bounded import BoundedLRURegistry, CapacityExceeded, MemoryLimits
from .hints import HintStore
from .models import (
    ApplyOutcome,
    ApplyState,
    Hint,
    HintStatus,
    Mutation,
    Operation,
    ReplayEnvelope,
    ReplayState,
    TopologyBinding,
    WriteResult,
)
from .replay import ReplayQueue
from .repair import RepairManager
from .storage import Replica
from .topology import Topology
from .tracing import TraceLog


class IdempotencyConflict(RuntimeError):
    pass


@dataclass
class RecoveryReport:
    elapsed_ms: float
    deadline_ms: float
    within_deadline: bool
    hints_dispatched: int
    replays_processed: int
    hints_applied: int
    hints_duplicate: int
    hints_stale_version: int
    hints_fenced_rerouted: int
    hints_quarantined: int
    repair_reports: List[Dict[str, Any]] = field(default_factory=list)
    remaining_active_hints: int = 0
    remaining_replay_queue: int = 0
    pending_repair_tasks: int = 0
    model_cost_ms: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


TERMINAL_HINT_STATUSES = {
    HintStatus.APPLIED,
    HintStatus.DUPLICATE,
    HintStatus.REROUTED_APPLIED,
    HintStatus.REROUTED_DUPLICATE,
    HintStatus.STALE_VERSION,
}


class Coordinator:
    def __init__(
        self,
        topology: Topology,
        replicas: Dict[str, Replica],
        tracer: TraceLog,
        limits: Optional[MemoryLimits] = None,
        coordinator_id: str = "coord-1",
    ):
        self.coordinator_id = coordinator_id
        self.topology = topology
        self.replicas = replicas
        self.tracer = tracer
        self.limits = limits or MemoryLimits()
        self.hints = HintStore(self.limits)
        self.replays = ReplayQueue(self.limits)
        self.repairs = RepairManager(self.limits)
        self.requests = BoundedLRURegistry[Mutation](
            "client_write_requests",
            self.limits.max_requests,
            self.limits.max_request_bytes,
        )
        self.request_seq = 0
        self.timestamp_counter = 1000
        self.virtual_now_ms = 0
        self.recovery_history: List[RecoveryReport] = []

    def write(
        self,
        key: str,
        columns: Optional[Dict[str, Any]] = None,
        value: Any = None,
        write_id: Optional[str] = None,
        timestamp: Optional[int] = None,
        operation: Operation | str = Operation.PUT,
    ) -> WriteResult:
        operation = Operation(operation)
        if write_id is not None and write_id in self.requests:
            original = self.requests.get(write_id)
            candidate = self._build_mutation(
                write_id=write_id,
                key=key,
                operation=operation,
                timestamp=timestamp if timestamp is not None else original.timestamp,
                columns=columns,
                value=value,
            )
            if candidate.fingerprint() != original.fingerprint():
                raise IdempotencyConflict(
                    f"write_id {write_id} was retried with a different payload"
                )
            mutation = original
            self.tracer.record("CLIENT_RETRY", write_id=write_id, key=key)
        else:
            self.request_seq += 1
            effective_write_id = write_id or f"w-{self.request_seq:06d}"
            if timestamp is None:
                self.timestamp_counter += 1
                timestamp = self.timestamp_counter
            mutation = self._build_mutation(
                write_id=effective_write_id,
                key=key,
                operation=operation,
                timestamp=timestamp,
                columns=columns,
                value=value,
            )
            self.requests.put(mutation.write_id, mutation)
            self.tracer.record(
                "CLIENT_WRITE",
                write_id=mutation.write_id,
                key=key,
                operation=mutation.operation.value,
                timestamp=mutation.timestamp,
            )
        return self.submit(mutation)

    def retry(self, write_id: str) -> WriteResult:
        mutation = self.requests.get(write_id)
        if mutation is None:
            raise KeyError(f"unknown client write {write_id}")
        self.tracer.record("CLIENT_RETRY", write_id=write_id, key=mutation.key)
        return self.submit(mutation)

    def delete(self, key: str, write_id: Optional[str] = None, timestamp: Optional[int] = None) -> WriteResult:
        return self.write(key, operation=Operation.DELETE, write_id=write_id, timestamp=timestamp)

    def _build_mutation(
        self,
        write_id: str,
        key: str,
        operation: Operation,
        timestamp: int,
        columns: Optional[Dict[str, Any]],
        value: Any,
    ) -> Mutation:
        normalized_columns = dict(columns or {})
        if operation is Operation.PUT and not normalized_columns and value is not None:
            normalized_columns = {"value": value}
        return Mutation(
            write_id=write_id,
            key=key,
            operation=operation,
            timestamp=timestamp,
            columns=normalized_columns,
            value=value,
            origin_coordinator=self.coordinator_id,
        )

    def submit(self, mutation: Mutation) -> WriteResult:
        view = self.topology.placement_for_key(mutation.key)
        primary_binding = self.topology.binding_for_slot(mutation.key, 0)
        acks: List[str] = []
        duplicates: List[str] = []
        hinted: List[Hint] = []
        failures: List[str] = []
        outcomes: List[ApplyOutcome] = []

        for slot, node_id in enumerate(view.range.placements):
            binding = self.topology.binding_for_slot(mutation.key, slot)
            node_info = self.topology.nodes.require(node_id)
            replica = self.replicas.get(node_id)
            if node_info.status == "UP" and replica is not None and replica.generation == node_info.generation:
                outcome = replica.apply_mutation(mutation, binding)
                outcomes.append(outcome)
                if outcome.state is ApplyState.APPLIED:
                    acks.append(node_id)
                elif outcome.state is ApplyState.DUPLICATE:
                    duplicates.append(node_id)
                else:
                    failures.append(f"{node_id}:{outcome.state.value}")
                self.tracer.record(
                    "WRITE_DELIVERY",
                    write_id=mutation.write_id,
                    key=mutation.key,
                    node_id=node_id,
                    generation=node_info.generation,
                    state=outcome.state.value,
                    reason=outcome.reason,
                )
            else:
                hint = self.hints.add(mutation, binding, created_at_ms=self.virtual_now_ms)
                hinted.append(hint)
                self.tracer.record(
                    "HINT_STORED",
                    hint_id=hint.hint_id,
                    write_id=mutation.write_id,
                    key=mutation.key,
                    target_node=binding.target_node,
                    target_generation=binding.target_generation,
                    range_id=binding.range_id,
                    ring_revision=binding.topology_version,
                )

        acknowledged = bool(acks or duplicates or hinted)
        result = WriteResult(
            write_id=mutation.write_id,
            key=mutation.key,
            mutation=mutation,
            acknowledged=acknowledged,
            acks=tuple(acks),
            duplicates=tuple(duplicates),
            hints=tuple(hinted),
            failures=tuple(failures),
            binding=primary_binding,
            delivery_outcomes=tuple(outcomes),
        )
        self.tracer.record(
            "WRITE_COMPLETED",
            write_id=mutation.write_id,
            key=mutation.key,
            acknowledged=acknowledged,
            acks=list(acks),
            duplicates=list(duplicates),
            hints=[hint.hint_id for hint in hinted],
            failures=failures,
        )
        return result

    def current_binding_for(self, binding: TopologyBinding) -> TopologyBinding:
        range_state = self.topology.ranges.require(binding.range_id)
        node_id = range_state.placements[binding.slot]
        node = self.topology.nodes.require(node_id)
        return TopologyBinding(
            topology_version=self.topology.version,
            range_id=range_state.range_id,
            range_epoch=range_state.epoch,
            start=range_state.start,
            end=range_state.end,
            target_node=node.node_id,
            target_generation=node.generation,
            slot=binding.slot,
        )

    def dispatch_hint(self, hint: Hint) -> str:
        hint.attempts += 1
        self.tracer.record(
            "HINT_DISPATCH",
            hint_id=hint.hint_id,
            write_id=hint.mutation.write_id,
            target_node=hint.binding.target_node,
            target_generation=hint.binding.target_generation,
        )

        if self.topology.is_current_binding(hint.binding, require_up=True):
            replica = self.replicas[hint.binding.target_node]
            outcome = replica.apply_mutation(hint.mutation, hint.binding)
            if outcome.state is ApplyState.APPLIED:
                self.hints.mark(hint, HintStatus.APPLIED, outcome.reason, "applied directly")
                disposition = "applied"
            elif outcome.state is ApplyState.DUPLICATE:
                self.hints.mark(hint, HintStatus.DUPLICATE, outcome.reason, "duplicate write_id")
                disposition = "duplicate"
            elif outcome.state in (ApplyState.STALE_VERSION, ApplyState.STALE_TOMBSTONE):
                self.hints.mark(hint, HintStatus.STALE_VERSION, outcome.reason, "version reconciliation")
                disposition = "stale_version"
            else:
                self.hints.mark(hint, HintStatus.DELIVERY_FAILED, outcome.reason)
                disposition = "failed"
            self.tracer.record(
                "HINT_DELIVERED",
                hint_id=hint.hint_id,
                write_id=hint.mutation.write_id,
                state=hint.status.value,
                reason=outcome.reason,
            )
            return disposition

        current = self.current_binding_for(hint.binding)
        reasons: List[str] = []
        if current.topology_version != hint.binding.topology_version:
            reasons.append("ring_revision_changed")
        if current.range_epoch != hint.binding.range_epoch:
            reasons.append("token_ownership_epoch_changed")
        if current.target_node != hint.binding.target_node:
            reasons.append("token_owner_changed")
        if current.target_generation != hint.binding.target_generation:
            reasons.append("target_generation_changed")
        if self.topology.nodes.require(current.target_node).status != "UP":
            reasons.append("target_down")

        if reasons == ["target_down"]:
            self.hints.mark(hint, HintStatus.PENDING, "target is down")
            return "pending"

        self.hints.mark(hint, HintStatus.FENCED, ";".join(reasons))
        self.tracer.record(
            "HINT_FENCED",
            hint_id=hint.hint_id,
            write_id=hint.mutation.write_id,
            reason=";".join(reasons),
            old_binding=hint.binding.to_dict(),
            current_binding=current.to_dict(),
            action="reroute_under_current_generation",
        )

        envelope = ReplayEnvelope(
            replay_id=f"replay-{hint.hint_id}",
            hint_id=hint.hint_id,
            mutation=hint.mutation,
            binding=current,
            reason=";".join(reasons),
            enqueued_seq=hint.created_seq,
            coalesce_key=f"{hint.mutation.write_id}:{current.target_node}:{current.range_epoch}",
        )
        try:
            self.replays.push(envelope)
            self.hints.mark(hint, HintStatus.REROUTE_QUEUED, ";".join(reasons), "queued as fenced replay")
            self.tracer.record(
                "REPLAY_ENQUEUED",
                replay_id=envelope.replay_id,
                hint_id=hint.hint_id,
                write_id=hint.mutation.write_id,
                target_node=current.target_node,
                target_generation=current.target_generation,
            )
            return "fenced_rerouted"
        except CapacityExceeded as exc:
            self.hints.mark(hint, HintStatus.QUARANTINED, str(exc), "replay queue full; repair must cover range")
            self.tracer.record(
                "HINT_QUARANTINED",
                hint_id=hint.hint_id,
                write_id=hint.mutation.write_id,
                reason=str(exc),
                tracked=True,
            )
            self._schedule_safety_repair(current)
            return "quarantined"

    def process_replay_queue(self, max_items: Optional[int] = None) -> Dict[str, int]:
        counts = {"processed": 0, "applied": 0, "duplicate": 0, "stale": 0, "requeued": 0, "quarantined": 0}
        while self.replays and (max_items is None or counts["processed"] < max_items):
            envelope = self.replays.pop()
            if envelope is None:
                break
            counts["processed"] += 1
            current = self.current_binding_for(envelope.binding)
            node_info = self.topology.nodes.require(current.target_node)
            if current != envelope.binding or node_info.status != "UP":
                envelope.attempts += 1
                if envelope.attempts >= 3:
                    hint = self.hints.get(envelope.hint_id)
                    if hint is not None:
                        self.hints.mark(hint, HintStatus.QUARANTINED, "topology kept changing", "repair scheduled")
                    counts["quarantined"] += 1
                    self.tracer.record("REPLAY_QUARANTINED", hint_id=envelope.hint_id, write_id=envelope.mutation.write_id)
                    self._schedule_safety_repair(current)
                else:
                    replacement = ReplayEnvelope(
                        replay_id=envelope.replay_id,
                        hint_id=envelope.hint_id,
                        mutation=envelope.mutation,
                        binding=current,
                        reason=envelope.reason,
                        enqueued_seq=envelope.enqueued_seq,
                        coalesce_key=envelope.coalesce_key,
                        attempts=envelope.attempts,
                        state=ReplayState.REQUEUED,
                    )
                    self.replays.push(replacement, coalesce_key=envelope.coalesce_key)
                    counts["requeued"] += 1
                continue

            replica = self.replicas[current.target_node]
            outcome = replica.apply_mutation(envelope.mutation, current)
            hint = self.hints.get(envelope.hint_id)
            if outcome.state is ApplyState.APPLIED:
                envelope.state = ReplayState.APPLIED
                counts["applied"] += 1
                if hint is not None:
                    self.hints.mark(hint, HintStatus.REROUTED_APPLIED, outcome.reason, "applied under current generation")
            elif outcome.state is ApplyState.DUPLICATE:
                envelope.state = ReplayState.DUPLICATE
                counts["duplicate"] += 1
                if hint is not None:
                    self.hints.mark(hint, HintStatus.REROUTED_DUPLICATE, outcome.reason, "same write already applied")
            elif outcome.state in (ApplyState.STALE_VERSION, ApplyState.STALE_TOMBSTONE):
                envelope.state = ReplayState.STALE_VERSION
                counts["stale"] += 1
                if hint is not None:
                    self.hints.mark(hint, HintStatus.STALE_VERSION, outcome.reason, "newer version wins")
            else:
                envelope.state = ReplayState.QUARANTINED
                counts["quarantined"] += 1
                if hint is not None:
                    self.hints.mark(hint, HintStatus.QUARANTINED, outcome.reason)
            self.tracer.record(
                "REPLAY_PROCESSED",
                replay_id=envelope.replay_id,
                hint_id=envelope.hint_id,
                write_id=envelope.mutation.write_id,
                state=envelope.state.value,
                outcome=outcome.state.value,
                reason=outcome.reason,
            )
        return counts

    def dispatch_due_hints(self) -> int:
        dispatched = 0
        for hint in self.hints.all():
            if hint.status in TERMINAL_HINT_STATUSES:
                continue
            if hint.status is HintStatus.REROUTE_QUEUED:
                continue
            self.dispatch_hint(hint)
            dispatched += 1
        return dispatched

    def _schedule_safety_repair(self, binding: TopologyBinding) -> None:
        try:
            self.repairs.add_range(
                self.topology,
                binding.range_id,
                target_node=binding.target_node,
            )
        except CapacityExceeded as exc:
            self.tracer.record("SAFETY_REPAIR_CAPACITY", range_id=binding.range_id, reason=str(exc))

    def run_repairs(self, max_frames_per_task: Optional[int] = 100) -> List[Dict[str, Any]]:
        reports: List[Dict[str, Any]] = []
        for task in self.repairs.pending_tasks():
            source_id = task.range.source_nodes[0]
            target_id = task.range.target_node
            source = self.replicas.get(source_id)
            target = self.replicas.get(target_id)
            if source is None or target is None:
                self.tracer.record(
                    "REPAIR_SKIPPED_MISSING_REPLICA",
                    task_id=task.task_id,
                    source=source_id,
                    target=target_id,
                )
                continue
            results = self.repairs.run_task(
                task,
                source,
                target,
                self.topology.token_for_key,
                max_frames=max_frames_per_task,
            )
            reports.append(
                {
                    "task_id": task.task_id,
                    "range_id": task.range.range_id,
                    "source": source_id,
                    "target": target_id,
                    "results": [result.to_dict() for result in results],
                }
            )
            self.tracer.record(
                "REPAIR_TASK_RUN",
                task_id=task.task_id,
                range_id=task.range.range_id,
                frames=len(results),
                rejected=sum(1 for result in results if not result.ok),
            )
        return reports

    def recover(self, deadline_ms: float = 10_000.0, run_repair: bool = True) -> RecoveryReport:
        started = time.perf_counter()
        hints_before = len(self.hints.all())
        dispatched = self.dispatch_due_hints()
        replay_counts = self.process_replay_queue()
        repair_reports = self.run_repairs() if run_repair else []
        elapsed_ms = (time.perf_counter() - started) * 1000.0

        statuses = self.hints.status_counts()
        report = RecoveryReport(
            elapsed_ms=round(elapsed_ms, 4),
            deadline_ms=deadline_ms,
            within_deadline=elapsed_ms <= deadline_ms,
            hints_dispatched=dispatched,
            replays_processed=replay_counts["processed"],
            hints_applied=statuses.get(HintStatus.APPLIED.value, 0)
            + statuses.get(HintStatus.REROUTED_APPLIED.value, 0),
            hints_duplicate=statuses.get(HintStatus.DUPLICATE.value, 0)
            + statuses.get(HintStatus.REROUTED_DUPLICATE.value, 0),
            hints_stale_version=statuses.get(HintStatus.STALE_VERSION.value, 0),
            hints_fenced_rerouted=statuses.get(HintStatus.REROUTE_QUEUED.value, 0)
            + statuses.get(HintStatus.REROUTED_APPLIED.value, 0)
            + statuses.get(HintStatus.REROUTED_DUPLICATE.value, 0),
            hints_quarantined=statuses.get(HintStatus.QUARANTINED.value, 0),
            repair_reports=repair_reports,
            remaining_active_hints=len(self.hints.active()),
            remaining_replay_queue=len(self.replays),
            pending_repair_tasks=len(self.repairs.pending_tasks()),
            model_cost_ms=round(
                dispatched * 0.02
                + replay_counts["processed"] * 0.05
                + sum(len(report_item["results"]) for report_item in repair_reports) * 0.1,
                4,
            ),
        )
        self.recovery_history.append(report)
        self.tracer.record(
            "RECOVERY_COMPLETED",
            elapsed_ms=report.elapsed_ms,
            within_deadline=report.within_deadline,
            hints_before=hints_before,
            remaining_active_hints=report.remaining_active_hints,
            remaining_replay_queue=report.remaining_replay_queue,
            pending_repair_tasks=report.pending_repair_tasks,
        )
        return report

    def watermarks(self) -> Dict[str, Any]:
        return {
            "token_ownership": self.topology.watermarks(),
            "hints": self.hints.watermark().to_dict(),
            "replay_queue": self.replays.watermark().to_dict(),
            "pending_repair_ranges": self.repairs.watermark().to_dict(),
            "trace": self.tracer.watermark(),
            "client_requests": self.requests.watermark().to_dict(),
            "replicas": {node_id: replica.memory_watermark() for node_id, replica in self.replicas.items()},
        }


class HandoffCluster:
    """Convenience facade binding topology, replicas and one coordinator."""

    def __init__(self, limits: Optional[MemoryLimits] = None, coordinator_id: str = "coord-1"):
        self.limits = limits or MemoryLimits()
        self.limits.validate()
        self.topology = Topology(
            max_nodes=self.limits.max_ownership_entries,
            max_ranges=self.limits.max_ownership_entries,
            max_ownership_bytes=self.limits.max_ownership_bytes,
            max_change_events=self.limits.max_trace_events,
        )
        self.tracer = TraceLog(self.limits.max_trace_events, self.limits.max_trace_bytes)
        self.replicas: Dict[str, Replica] = {}
        self.coordinator = Coordinator(
            self.topology,
            self.replicas,
            self.tracer,
            self.limits,
            coordinator_id,
        )

    def add_node(self, node_id: str, generation: int = 1, status: str = "UP") -> Replica:
        self.topology.add_node(node_id, generation=generation, status=status)
        replica = Replica(
            node_id,
            generation=generation,
            max_partitions=self.limits.max_partitions_per_replica,
            max_columns_per_partition=self.limits.max_columns_per_partition,
        )
        self.replicas[node_id] = replica
        return replica

    def add_range(self, range_id: str, start: int, end: int, placements: Sequence[str]):
        return self.topology.add_range(range_id, start, end, placements)

    def take_down(self, node_id: str) -> None:
        self.topology.set_status(node_id, "DOWN")
        self.tracer.record("NODE_DOWN", node_id=node_id)

    def bring_up(self, node_id: str, bump_generation: bool = False) -> None:
        if bump_generation:
            node = self.topology.bump_generation(node_id, status="UP")
            self.replicas[node_id].set_generation(node.generation)
        else:
            self.topology.set_status(node_id, "UP")
        self.tracer.record("NODE_UP", node_id=node_id, bump_generation=bump_generation)

    def rebalance(self, range_id: str, placements: Sequence[str], reason: str) -> None:
        self.topology.reassign_range(range_id, placements, reason)
        for node_id in placements:
            node = self.topology.nodes.require(node_id)
            if node_id in self.replicas:
                self.replicas[node_id].set_generation(node.generation)

    def write(self, *args: Any, **kwargs: Any) -> WriteResult:
        return self.coordinator.write(*args, **kwargs)

    def delete(self, *args: Any, **kwargs: Any) -> WriteResult:
        return self.coordinator.delete(*args, **kwargs)

    def retry(self, write_id: str) -> WriteResult:
        return self.coordinator.retry(write_id)

    def dispatch_hint(self, hint: Hint) -> str:
        return self.coordinator.dispatch_hint(hint)

    def process_replay_queue(self, max_items: Optional[int] = None) -> Dict[str, int]:
        return self.coordinator.process_replay_queue(max_items)

    def recover(self, deadline_ms: float = 10_000.0, run_repair: bool = True) -> RecoveryReport:
        return self.coordinator.recover(deadline_ms, run_repair)

    def run_repairs(self):
        return self.coordinator.run_repairs()

    def read(self, node_id: str, key: str):
        return self.replicas[node_id].read(key)

    def watermarks(self) -> Dict[str, Any]:
        return self.coordinator.watermarks()

    @property
    def hints(self) -> HintStore:
        return self.coordinator.hints

    @property
    def replay_queue(self) -> ReplayQueue:
        return self.coordinator.replays

    @property
    def repair_manager(self) -> RepairManager:
        return self.coordinator.repairs
