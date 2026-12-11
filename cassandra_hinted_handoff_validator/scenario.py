"""Deterministic end-to-end incident scenario and acceptance aggregation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .coordinator import HandoffCluster, RecoveryReport
from .legacy import LegacyNegativeReport, run_legacy_negative_control
from .models import ColumnState, Mutation, Operation
from .repair import RepairFrame
from .performance import run_modeled_benchmark
from .repair import RepairFrameResult
from .topology import TOKEN_SPACE, find_key_in_range
from .validator import SafetyValidator, ValidationReport


@dataclass
class IncidentReport:
    cluster: HandoffCluster
    keys: Dict[str, str]
    expectations: Dict[str, Any]
    recovery: RecoveryReport
    validation: ValidationReport
    performance: Dict[str, Any]
    legacy: LegacyNegativeReport
    mixed_frame_result: Optional[RepairFrameResult] = None
    repair_run_reports: List[Dict[str, Any]] = field(default_factory=list)
    sequence: List[Dict[str, Any]] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return self.validation.passed and self.performance["passed"] and self.legacy.reproduced

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task": "cassandra-hinted-handoff-validator",
            "passed": self.passed,
            "keys": self.keys,
            "expectations": self.expectations,
            "sequence": self.sequence,
            "recovery": self.recovery.to_dict(),
            "validation": self.validation.to_dict(),
            "performance": self.performance,
            "legacy_negative_control": self.legacy.to_dict(),
            "mixed_frame_result": self.mixed_frame_result.to_dict() if self.mixed_frame_result else None,
            "repair_run_reports": self.repair_run_reports,
            "hint_dispositions": self.cluster.hints.dispositions(),
            "repair_manager": self.cluster.repair_manager.to_dict(),
            "topology": self.cluster.topology.snapshot(),
            "watermarks": self.cluster.watermarks(),
            "trace": self.cluster.tracer.to_list(),
        }


def build_incident_cluster() -> tuple[HandoffCluster, Dict[str, str]]:
    cluster = HandoffCluster()
    for node_id, generation in (
        ("n-old", 1),
        ("n-new", 1),
        ("n-b", 1),
        ("n-c", 1),
        ("n-ok", 1),
    ):
        cluster.add_node(node_id, generation=generation)

    cluster.add_range("R1", 0, 3_333_333, ["n-old", "n-b"])
    cluster.add_range("R2", 3_333_333, 6_666_666, ["n-c", "n-b"])
    cluster.add_range("R3", 6_666_666, TOKEN_SPACE, ["n-ok", "n-b"])

    keys = {
        "retry": find_key_in_range(0, 3_333_333, "retry"),
        "late": find_key_in_range(0, 3_333_333, "late"),
        "delete": find_key_in_range(3_333_333, 6_666_666, "delete"),
        "generation": find_key_in_range(3_333_333, 6_666_666, "generation"),
        "repair": find_key_in_range(3_333_333, 6_666_666, "repair"),
        "ok": find_key_in_range(6_666_666, TOKEN_SPACE, "ok"),
    }
    return cluster, keys


def run_incident() -> IncidentReport:
    cluster, keys = build_incident_cluster()
    sequence: List[Dict[str, Any]] = []

    def record(step: str, **details: Any) -> None:
        sequence.append({"step": step, **details})

    # Unaffected range is healthy before the failure.
    ok_write = cluster.write(keys["ok"], value="ok-v1", write_id="w-ok-initial", timestamp=10)
    record("initial_unaffected_write", acknowledged=ok_write.acknowledged, acks=ok_write.acks)

    # Two replica failures create hints for two different token ranges.
    cluster.take_down("n-old")
    cluster.take_down("n-c")
    record("replica_failures", down=["n-old", "n-c"])

    retry_write = cluster.write(
        keys["retry"], value="retry-v1", write_id="w-retry-1", timestamp=100
    )
    retry_hint = retry_write.hints[0]
    record(
        "write_with_hint_for_old_owner",
        write_id="w-retry-1",
        hint_id=retry_hint.hint_id,
        target=retry_hint.binding.target_node,
        binding=retry_hint.binding.to_dict(),
        acks=retry_write.acks,
    )

    late_only_write = cluster.write(
        keys["late"], value="late-only-v1", write_id="w-late-only", timestamp=110
    )
    late_hint = late_only_write.hints[0]
    record("write_without_client_retry_needs_hint", hint_id=late_hint.hint_id)

    old_update = cluster.write(
        keys["delete"], value="old-value", write_id="w-old-update", timestamp=100
    )
    update_hint = old_update.hints[0]
    delete_write = cluster.delete(keys["delete"], write_id="w-delete-1", timestamp=200)
    delete_hint = delete_write.hints[0]
    record(
        "old_update_then_newer_delete_hints",
        update_hint=update_hint.hint_id,
        delete_hint=delete_hint.hint_id,
        timestamps={"update": 100, "delete": 200},
    )

    generation_write = cluster.write(
        keys["generation"], value="gen-v1", write_id="w-gen-1", timestamp=120
    )
    generation_hint = generation_write.hints[0]
    record("second_hint_targets_node_that_will_restart", hint_id=generation_hint.hint_id)

    # Token ring change: old owner is replaced by a new node in the same slot.
    cluster.rebalance("R1", ["n-new", "n-b"], reason="replace permanently failed n-old")
    record(
        "token_ring_change",
        range_id="R1",
        old_owner="n-old",
        new_owner="n-new",
        topology_version=cluster.topology.version,
        range_epoch=cluster.topology.ranges.require("R1").epoch,
    )

    # Client timeout retry uses the same write identity and current ownership.
    retry_result = cluster.retry("w-retry-1")
    record(
        "client_retry_after_ring_change",
        write_id="w-retry-1",
        acks=retry_result.acks,
        duplicates=retry_result.duplicates,
        binding=retry_result.binding.to_dict() if retry_result.binding else None,
    )

    # A late old-generation hint is intercepted at the coordinator fence.
    retry_hint_disposition = cluster.dispatch_hint(retry_hint)
    cluster.process_replay_queue()
    late_hint_disposition = cluster.dispatch_hint(late_hint)
    cluster.process_replay_queue()
    record(
        "late_old_owner_hints_fenced",
        retry_hint_disposition=retry_hint_disposition,
        late_hint_disposition=late_hint_disposition,
        retry_hint_status=cluster.hints.require(retry_hint.hint_id).status.value,
        late_hint_status=cluster.hints.require(late_hint.hint_id).status.value,
    )

    # The second target restarts with a new node generation.
    cluster.bring_up("n-c", bump_generation=True)
    record("node_c_restarted_with_new_generation", generation=cluster.topology.nodes.require("n-c").generation)

    recovery = cluster.recover(deadline_ms=10_000.0, run_repair=False)
    record(
        "generation_change_recovery_replayed",
        report=recovery.to_dict(),
        update_hint_status=cluster.hints.require(update_hint.hint_id).status.value,
        delete_hint_status=cluster.hints.require(delete_hint.hint_id).status.value,
        generation_hint_status=cluster.hints.require(generation_hint.hint_id).status.value,
    )

    # Cross-generation repair: an invalid spliced stream is rejected wholesale.
    repair_task_r2 = cluster.repair_manager.add_range(
        cluster.topology, "R2", target_node="n-c", source_nodes=("n-b",)
    )
    mixed_columns = (
        ColumnState(
            key=keys["repair"],
            column="name",
            write_id="w-mixed-name-gen1",
            timestamp=300,
            value="old-name-from-generation-1",
            operation=Operation.PUT,
            topology_version=1,
            node_generation=1,
            snapshot_epoch=1,
        ),
        ColumnState(
            key=keys["repair"],
            column="city",
            write_id="w-mixed-city-gen2",
            timestamp=310,
            value="new-city-from-generation-2",
            operation=Operation.PUT,
            topology_version=3,
            node_generation=2,
            snapshot_epoch=3,
        ),
    )
    mixed_frame = RepairFrame(
        task_id=repair_task_r2.task_id,
        frame_id="mixed-cross-generation-frame",
        repair_epoch=repair_task_r2.repair_epoch,
        range_id="R2",
        ring_revision=repair_task_r2.range.ring_revision,
        range_epoch=repair_task_r2.range.range_epoch,
        partition_key=keys["repair"],
        token=cluster.topology.token_for_key(keys["repair"]),
        snapshot_epoch=repair_task_r2.range.ring_revision,
        columns=mixed_columns,
    ).with_checksum()
    mixed_result = cluster.repair_manager.submit_frame(mixed_frame, cluster.replicas["n-c"])
    record("cross_generation_mixed_frame_rejected", result=mixed_result.to_dict())

    # A consistent current-generation snapshot repairs the missing partition.
    good_mutation = Mutation(
        write_id="w-repair-consistent",
        key=keys["repair"],
        operation=Operation.PUT,
        timestamp=400,
        columns={"name": "consistent-name", "city": "consistent-city"},
    )
    cluster.replicas["n-b"].apply_mutation(
        good_mutation,
        cluster.topology.binding_for_target(keys["repair"], "n-b"),
    )
    good_frame = cluster.repair_manager.build_frame(
        repair_task_r2,
        cluster.replicas["n-b"],
        keys["repair"],
        cluster.topology.token_for_key,
    )
    good_result = cluster.repair_manager.submit_frame(good_frame, cluster.replicas["n-c"])
    record("consistent_repair_frame_applied", result=good_result.to_dict())

    # Range-level repairs also reconcile R1 and the rest of R2.
    repair_task_r1 = cluster.repair_manager.add_range(
        cluster.topology, "R1", target_node="n-new", source_nodes=("n-b",)
    )
    r1_results = cluster.repair_manager.run_task(
        repair_task_r1,
        cluster.replicas["n-b"],
        cluster.replicas["n-new"],
        cluster.topology.token_for_key,
    )
    r2_results = cluster.repair_manager.run_task(
        repair_task_r2,
        cluster.replicas["n-b"],
        cluster.replicas["n-c"],
        cluster.topology.token_for_key,
    )
    repair_run_reports = [
        {"task_id": repair_task_r1.task_id, "results": [result.to_dict() for result in r1_results]},
        {"task_id": repair_task_r2.task_id, "results": [result.to_dict() for result in r2_results]},
    ]
    record(
        "range_repair_completed",
        r1_frames=len(r1_results),
        r2_frames=len(r2_results),
        rejected_frames=cluster.repair_manager.total_rejected_frames,
    )

    expectations = {
        "tombstone_key": keys["delete"],
        "tombstone_nodes": ["n-c", "n-b"],
        "keys": {
            keys["retry"]: {
                "nodes": {"n-new": "retry-v1", "n-b": "retry-v1"},
            },
            keys["late"]: {
                "nodes": {"n-new": "late-only-v1", "n-b": "late-only-v1"},
            },
            keys["delete"]: {
                "deleted": True,
                "nodes": {"n-c": None, "n-b": None},
            },
            keys["generation"]: {
                "nodes": {"n-c": "gen-v1", "n-b": "gen-v1"},
            },
            keys["repair"]: {
                "columns": True,
                "nodes": {
                    "n-c": {"name": "consistent-name", "city": "consistent-city"},
                    "n-b": {"name": "consistent-name", "city": "consistent-city"},
                },
            },
            keys["ok"]: {
                "nodes": {"n-ok": "ok-v1", "n-b": "ok-v1"},
            },
        },
        "unaffected_reads": [
            ("n-ok", keys["ok"], "ok-v1"),
            ("n-b", keys["ok"], "ok-v1"),
        ],
    }

    validation = SafetyValidator.validate_incident(cluster, expectations, recovery)
    performance = run_modeled_benchmark()
    legacy = run_legacy_negative_control()

    return IncidentReport(
        cluster=cluster,
        keys=keys,
        expectations=expectations,
        recovery=recovery,
        validation=validation,
        performance=performance,
        legacy=legacy,
        mixed_frame_result=mixed_result,
        repair_run_reports=repair_run_reports,
        sequence=sequence,
    )
