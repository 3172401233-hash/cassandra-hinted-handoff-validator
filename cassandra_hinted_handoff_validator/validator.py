"""Executable safety invariants for the Cassandra handoff scenario."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .coordinator import HandoffCluster, RecoveryReport


@dataclass
class CheckResult:
    property: str
    passed: bool
    detail: str
    evidence: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"property": self.property, "passed": self.passed, "detail": self.detail, "evidence": self.evidence}


@dataclass
class ValidationReport:
    passed: bool
    checks: List[CheckResult]
    failures: List[CheckResult]
    summary: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "checks": [check.to_dict() for check in self.checks],
            "failures": [check.to_dict() for check in self.failures],
            "summary": self.summary,
        }


class SafetyValidator:
    @staticmethod
    def validate_incident(
        cluster: HandoffCluster,
        expectations: Dict[str, Dict[str, Any]],
        recovery: Optional[RecoveryReport] = None,
    ) -> ValidationReport:
        checks: List[CheckResult] = []
        checks.append(SafetyValidator.exactly_one_application(cluster))
        checks.append(SafetyValidator.fenced_hints_are_traced(cluster))
        checks.append(SafetyValidator.no_unresolved_hints(cluster))
        checks.append(SafetyValidator.tombstone_order(cluster, expectations))
        checks.append(SafetyValidator.expected_final_state(cluster, expectations))
        checks.append(SafetyValidator.repair_generation_isolation(cluster))
        checks.append(SafetyValidator.bounded_memory(cluster))
        checks.append(SafetyValidator.unaffected_ranges(cluster, expectations))
        if recovery is not None:
            checks.append(SafetyValidator.recovery_deadline(recovery))
        checks.append(SafetyValidator.trace_completeness(cluster))

        failures = [check for check in checks if not check.passed]
        summary = {
            "check_count": len(checks),
            "passed_count": len(checks) - len(failures),
            "failure_count": len(failures),
            "hint_status_counts": cluster.hints.status_counts(),
            "trace_event_counts": cluster.tracer.kinds(),
            "repair_status_counts": cluster.repair_manager.status_counts(),
            "watermarks": cluster.watermarks(),
        }
        return ValidationReport(not failures, checks, failures, summary)

    @staticmethod
    def exactly_one_application(cluster: HandoffCluster) -> CheckResult:
        offenders: List[str] = []
        counts: Dict[str, int] = {}
        for node_id, replica in cluster.replicas.items():
            for write_id, count in replica.application_counts.items():
                counts[f"{node_id}:{write_id}"] = count
                if count > 1:
                    offenders.append(f"{node_id}:{write_id}={count}")
        return CheckResult(
            "each write is applied at most once to each replica generation",
            not offenders,
            "ok" if not offenders else "duplicate applications: " + ", ".join(offenders),
            {"application_counts": counts},
        )

    @staticmethod
    def fenced_hints_are_traced(cluster: HandoffCluster) -> CheckResult:
        fenced_events = cluster.tracer.events("HINT_FENCED")
        reroute_events = cluster.tracer.events("REPLAY_ENQUEUED")
        bad: List[str] = []
        for event in fenced_events:
            hint_id = event.payload.get("hint_id")
            if not cluster.tracer.for_hint(hint_id):
                bad.append(hint_id or "unknown")
        if len(fenced_events) != len(reroute_events):
            bad.append(f"fenced={len(fenced_events)} reroute_enqueued={len(reroute_events)}")
        return CheckResult(
            "stale-generation hints are fenced and tracked instead of silently dropped",
            not bad,
            f"{len(fenced_events)} fenced hints, {len(reroute_events)} replay envelopes"
            if not bad else "; ".join(bad),
            {"fenced": len(fenced_events), "rerouted": len(reroute_events)},
        )

    @staticmethod
    def no_unresolved_hints(cluster: HandoffCluster) -> CheckResult:
        active = cluster.hints.active()
        quarantined = [hint.hint_id for hint in cluster.hints.all() if hint.status.value == "QUARANTINED"]
        replay_depth = len(cluster.replay_queue)
        pending_repairs = len(cluster.repair_manager.pending_tasks())
        passed = not active and not quarantined and replay_depth == 0
        return CheckResult(
            "all confirmed hints reach a terminal reconciled disposition",
            passed,
            "all hints terminal" if passed else (
                f"active={[hint.hint_id for hint in active]}, quarantined={quarantined}, "
                f"replay={replay_depth}, pending_repairs={pending_repairs}"
            ),
            {
                "active": [hint.hint_id for hint in active],
                "quarantined": quarantined,
                "replay_queue_depth": replay_depth,
                "pending_repair_tasks": pending_repairs,
            },
        )

    @staticmethod
    def tombstone_order(cluster: HandoffCluster, expectations: Dict[str, Dict[str, Any]]) -> CheckResult:
        key = expectations.get("tombstone_key")
        if not key:
            return CheckResult("delete wins over older delayed update", True, "no tombstone expectation")
        offenders: List[str] = []
        for node_id in expectations["tombstone_nodes"]:
            read = cluster.read(node_id, key)
            if not read.deleted:
                offenders.append(f"{node_id}:value={read.value!r}")
        return CheckResult(
            "delete tombstone wins even when old update hint replays later",
            not offenders,
            "tombstone visible on all expected replicas" if not offenders else "; ".join(offenders),
            {"key": key, "nodes": expectations["tombstone_nodes"]},
        )

    @staticmethod
    def expected_final_state(cluster: HandoffCluster, expectations: Dict[str, Dict[str, Any]]) -> CheckResult:
        failures: List[str] = []
        evidence: Dict[str, Any] = {}
        for key, expectation in expectations.get("keys", {}).items():
            for node_id, expected in expectation["nodes"].items():
                read = cluster.read(node_id, key)
                actual_columns = {name: column.value for name, column in read.columns.items()}
                actual = None if read.deleted else (actual_columns if expectation.get("columns") else read.value)
                evidence[f"{node_id}:{key}"] = {"expected": expected, "actual": actual, "deleted": read.deleted}
                if expectation.get("deleted"):
                    if not read.deleted:
                        failures.append(f"{node_id}:{key} expected deleted, got {read.as_dict()}")
                elif expectation.get("columns"):
                    if actual_columns != expected:
                        failures.append(f"{node_id}:{key} columns expected {expected}, got {actual_columns}")
                elif read.deleted or read.value != expected:
                    failures.append(f"{node_id}:{key} expected {expected!r}, got {read.value!r}")
        return CheckResult(
            "final replica state matches the version-ordered expected state",
            not failures,
            f"{len(expectations.get('keys', {}))} keys verified" if not failures else "; ".join(failures),
            evidence,
        )

    @staticmethod
    def repair_generation_isolation(cluster: HandoffCluster) -> CheckResult:
        rejected = cluster.repair_manager.total_rejected_frames
        mixed_target = cluster.replicas.get("n-c")
        splice = False
        if mixed_target is not None:
            read = mixed_target.read("k-repair")
            columns = {name: column.value for name, column in read.columns.items()}
            splice = columns.get("name") == "old-name-from-generation-1" and columns.get("city") == "new-city-from-generation-2"
        passed = rejected >= 1 and not splice
        return CheckResult(
            "cross-generation repair frames are rejected and consistent snapshots apply atomically",
            passed,
            f"rejected_mixed_frames={rejected}, spliced_partition={splice}",
            {
                "rejected_frames": rejected,
                "total_applied_frames": cluster.repair_manager.total_frames_applied,
                "spliced_partition": splice,
                "task_report": cluster.repair_manager.to_dict(),
            },
        )

    @staticmethod
    def bounded_memory(cluster: HandoffCluster) -> CheckResult:
        violations: List[str] = []
        marks: List[Dict[str, Any]] = []

        def walk(value: Any, path: str) -> None:
            if isinstance(value, dict):
                if all(field in value for field in ("items", "max_items", "bytes", "max_bytes")):
                    marks.append({path: value})
                    if value["items"] > value["max_items"] or value["bytes"] > value["max_bytes"]:
                        violations.append(f"{path}:{value}")
                for key, child in value.items():
                    if key not in ("replicas",):
                        walk(child, f"{path}.{key}" if path else str(key))
            elif isinstance(value, list):
                for index, child in enumerate(value):
                    walk(child, f"{path}[{index}]")

        watermarks = cluster.watermarks()
        for name in ("token_ownership", "hints", "replay_queue", "pending_repair_ranges", "trace", "client_requests"):
            walk(watermarks.get(name), name)
        for node_id, mark in watermarks["replicas"].items():
            walk(mark.get("ledger"), f"replica_ledger.{node_id}")
        return CheckResult(
            "hint, repair range, token ownership and replay queue stay under hard caps",
            not violations,
            "all watermarks within limits" if not violations else "; ".join(violations),
            {"marks": marks},
        )

    @staticmethod
    def unaffected_ranges(cluster: HandoffCluster, expectations: Dict[str, Dict[str, Any]]) -> CheckResult:
        failures: List[str] = []
        for node_id, key, expected in expectations.get("unaffected_reads", []):
            read = cluster.read(node_id, key)
            if read.deleted or read.value != expected:
                failures.append(f"{node_id}:{key}={read.value!r}")
        unaffected_node, unaffected_key, _ = expectations["unaffected_reads"][0]
        after = cluster.coordinator.write(
            unaffected_key,
            value="after-recovery",
            write_id="w-unaffected-after",
            timestamp=600,
        )
        if not after.acknowledged:
            failures.append("post-recovery write to unaffected range was not acknowledged")
        read = cluster.read(unaffected_node, unaffected_key)
        if read.value != "after-recovery":
            failures.append(
                f"post-recovery write not visible on {unaffected_node} for {unaffected_key}"
            )
        return CheckResult(
            "unaffected token ranges continue normal read/write during and after recovery",
            not failures,
            "ok" if not failures else "; ".join(failures),
            {"post_recovery_write_id": "w-unaffected-after", "key": unaffected_key},
        )

    @staticmethod
    def recovery_deadline(recovery: RecoveryReport) -> CheckResult:
        passed = recovery.within_deadline and recovery.model_cost_ms <= recovery.deadline_ms
        return CheckResult(
            f"failure recovery completes within {recovery.deadline_ms:.0f} ms",
            passed,
            f"wall={recovery.elapsed_ms:.3f}ms model={recovery.model_cost_ms:.3f}ms",
            recovery.to_dict(),
        )

    @staticmethod
    def trace_completeness(cluster: HandoffCluster) -> CheckResult:
        hint_ids = {hint.hint_id for hint in cluster.hints.all()}
        traced_hint_ids = {
            event.payload.get("hint_id")
            for event in cluster.tracer.events()
            if event.payload.get("hint_id")
        }
        missing = sorted(hint_ids - traced_hint_ids)
        passed = not missing and cluster.tracer.dropped_events == 0
        return CheckResult(
            "every hint has a traceable lifecycle and no audit events were dropped",
            passed,
            f"{len(hint_ids)} hints all traced" if passed else f"untraced={missing}",
            {"hint_count": len(hint_ids), "traced_hint_count": len(hint_ids & traced_hint_ids),
             "dropped_trace_events": cluster.tracer.dropped_events},
        )
