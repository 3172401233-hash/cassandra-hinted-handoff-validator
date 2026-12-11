"""Deterministic randomized interleaving of failures, retries and repairs."""

from __future__ import annotations

import random
from typing import Any, Dict, List

from .bounded import CapacityExceeded, MemoryLimits
from .coordinator import HandoffCluster
from .validator import SafetyValidator


def run_chaos(seed: int = 20261212, steps: int = 120) -> Dict[str, Any]:
    rng = random.Random(seed)
    limits = MemoryLimits(
        max_hints=4096,
        max_hint_bytes=64 * 1024 * 1024,
        max_repair_ranges=256,
        max_repair_bytes=16 * 1024 * 1024,
        max_ownership_entries=256,
        max_ownership_bytes=4 * 1024 * 1024,
        max_replay_items=4096,
        max_replay_bytes=64 * 1024 * 1024,
        max_trace_events=16_384,
        max_trace_bytes=4 * 1024 * 1024,
    )
    cluster = HandoffCluster(limits)
    for node_id in ("n0", "n1", "n2", "n3", "n4"):
        cluster.add_node(node_id)

    cluster.add_range("R0", 0, 2_500_000, ["n0", "n1"])
    cluster.add_range("R1", 2_500_000, 5_000_000, ["n1", "n2"])
    cluster.add_range("R2", 5_000_000, 7_500_000, ["n2", "n3"])
    cluster.add_range("R3", 7_500_000, 10_000_000, ["n3", "n0"])

    keys = [f"chaos-key-{index:02d}" for index in range(48)]
    expected: Dict[str, Any] = {}
    failures: List[str] = []
    hint_count = 0

    for step in range(steps):
        if step > 0 and step % 23 == 0:
            cluster.bring_up(rng.choice(("n0", "n1", "n2", "n3")), bump_generation=True)
        if step > 0 and step % 37 == 0:
            cluster.take_down(rng.choice(("n0", "n1", "n2", "n3")))
        if step == steps // 2:
            cluster.rebalance("R0", ["n4", "n1"], "chaos replacement of n0")

        key = rng.choice(keys)
        write_id = f"chaos-w-{seed}-{step}"
        timestamp = 20_000 + step
        try:
            if rng.random() < 0.22:
                result = cluster.delete(key, write_id=write_id, timestamp=timestamp)
                expected[key] = result.mutation
            else:
                value = f"value-{step}-{rng.randrange(1_000_000)}"
                result = cluster.write(
                    key, value=value, write_id=write_id, timestamp=timestamp
                )
                expected[key] = result.mutation
        except CapacityExceeded as exc:
            failures.append(f"capacity at step {step}: {exc}")
            continue

        hint_count += len(result.hints)
        for hint in result.hints:
            cluster.dispatch_hint(hint)
        cluster.process_replay_queue()

        if step % 12 == 0:
            cluster.coordinator.dispatch_due_hints()
            cluster.process_replay_queue()

    for node_id in ("n0", "n1", "n2", "n3", "n4"):
        cluster.bring_up(node_id)

    recovery = cluster.recover(deadline_ms=10_000.0, run_repair=False)

    # Explicit repair convergence, including migration from replaced n0 to n4.
    repair_plan = (
        ("R0", "n4", "n0"),
        ("R0", "n1", "n4"),
        ("R1", "n2", "n1"),
        ("R1", "n1", "n2"),
        ("R2", "n3", "n2"),
        ("R2", "n2", "n3"),
        ("R3", "n0", "n3"),
        ("R3", "n3", "n0"),
    )
    repair_frames = 0
    for range_id, target_node, source_node in repair_plan:
        task = cluster.repair_manager.add_range(
            cluster.topology, range_id, target_node=target_node, source_nodes=(source_node,)
        )
        results = cluster.repair_manager.run_task(
            task,
            cluster.replicas[source_node],
            cluster.replicas[target_node],
            cluster.topology.token_for_key,
        )
        repair_frames += len(results)

    mismatches: List[str] = []
    final_placement = {
        "R0": ["n4", "n1"],
        "R1": ["n1", "n2"],
        "R2": ["n2", "n3"],
        "R3": ["n3", "n0"],
    }
    key_range = {}
    for range_id, (start, end) in {
        "R0": (0, 2_500_000),
        "R1": (2_500_000, 5_000_000),
        "R2": (5_000_000, 7_500_000),
        "R3": (7_500_000, 10_000_000),
    }.items():
        for key in keys:
            if start <= cluster.topology.token_for_key(key) < end:
                key_range[key] = range_id

    for key, mutation in expected.items():
        for node_id in final_placement[key_range[key]]:
            read = cluster.read(node_id, key)
            if mutation.operation.value == "DELETE":
                if not read.deleted:
                    mismatches.append(f"{node_id}:{key} expected deleted")
            elif read.deleted or read.value != mutation.columns.get("value"):
                mismatches.append(
                    f"{node_id}:{key} expected {mutation.columns.get('value')!r}, got {read.value!r}"
                )

    duplicate_applications = []
    for node_id, replica in cluster.replicas.items():
        for write_id, count in replica.application_counts.items():
            if count > 1:
                duplicate_applications.append(f"{node_id}:{write_id}={count}")

    bounded_check = SafetyValidator.bounded_memory(cluster)
    trace_dropped = cluster.tracer.dropped_events
    passed = (
        not failures
        and not mismatches
        and not duplicate_applications
        and not cluster.hints.active()
        and not [h for h in cluster.hints.all() if h.status.value == "QUARANTINED"]
        and len(cluster.replay_queue) == 0
        and bounded_check.passed
        and trace_dropped == 0
        and recovery.within_deadline
    )
    return {
        "seed": seed,
        "steps": steps,
        "passed": passed,
        "failures": failures,
        "mismatches": mismatches[:20],
        "duplicate_applications": duplicate_applications,
        "hint_count": len(cluster.hints.all()),
        "generated_hint_events": hint_count,
        "repair_frames": repair_frames,
        "recovery": recovery.to_dict(),
        "bounded_check": bounded_check.to_dict(),
        "trace_dropped_events": trace_dropped,
        "hint_status_counts": cluster.hints.status_counts(),
        "watermarks": cluster.watermarks(),
    }


def run_chaos_suite(seeds=(1, 7, 42, 99, 2026), steps: int = 120) -> Dict[str, Any]:
    reports = [run_chaos(seed=seed, steps=steps) for seed in seeds]
    return {
        "passed": all(report["passed"] for report in reports),
        "seeds": [report["seed"] for report in reports],
        "reports": reports,
    }
