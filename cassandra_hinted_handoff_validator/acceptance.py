"""Strict acceptance report generation for the Cassandra handoff task."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from .scenario import run_incident

DEFAULT_REPORT_PATH = Path("artifacts/cassandra-hinted-handoff-report.json")


@dataclass
class AcceptanceReport:
    passed: bool
    report: Dict[str, Any]
    output_path: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {"passed": self.passed, "output_path": self.output_path, "report": self.report}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def run_acceptance(
    output_path: Optional[str | os.PathLike[str]] = DEFAULT_REPORT_PATH,
    strict: bool = False,
) -> AcceptanceReport:
    incident = run_incident()
    report = incident.to_dict()
    report["uid"] = "81430"
    report["generated_at_utc"] = _now_iso()
    report["requirements"] = build_requirement_matrix(incident)
    report["acceptance_passed"] = bool(incident.passed and all(
        item["passed"] for item in report["requirements"]
    ))

    path: Optional[Path] = None
    if output_path is not None:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8")

    result = AcceptanceReport(report["acceptance_passed"], report, str(path) if path else None)
    if strict and not result.passed:
        raise SystemExit("acceptance checks failed; see report for details")
    return result


def build_requirement_matrix(incident) -> list[Dict[str, Any]]:
    validation = incident.validation
    checks_by_property = {check.property: check for check in validation.checks}
    recovery = incident.recovery
    performance = incident.performance
    saturated = performance["saturated_fault_window"]

    def check(property_prefix: str) -> bool:
        for property_name, check_result in checks_by_property.items():
            if property_name.startswith(property_prefix):
                return check_result.passed
        return False

    return [
        {
            "id": "R1_EXACT_ONCE_FENCED",
            "requirement": "每条写入只在对应节点代次和 token 所有权下应用一次",
            "passed": check("each write is applied at most once"),
            "evidence": "replica application counts and idempotency ledger",
        },
        {
            "id": "R2_OLD_HINT_NEVER_RAW_NEW_OWNER",
            "requirement": "旧 hint 不能直接写入取代它的新副本",
            "passed": check("stale-generation hints are fenced"),
            "evidence": f"{len(incident.cluster.tracer.events('HINT_FENCED'))} HINT_FENCED events",
        },
        {
            "id": "R3_CONFIRMED_WRITE_NOT_LOST",
            "requirement": "已确认写入不能永久消失",
            "passed": check("all confirmed hints reach a terminal reconciled"),
            "evidence": "fenced hints are replayed under current binding or scheduled repair",
        },
        {
            "id": "R4_DELETE_UPDATE_RETRY_CONVERGE",
            "requirement": "删除、更新和重试保持最终一致且乱序重放不复活删除",
            "passed": check("delete tombstone wins") and check("final replica state"),
            "evidence": "version keys (timestamp, write_id) and tombstone reconciliation",
        },
        {
            "id": "R5_LOST_HINT_TRACEABLE",
            "requirement": "丢失/隔离 hint 必须可追踪",
            "passed": check("every hint has a traceable lifecycle"),
            "evidence": f"{len(incident.cluster.hints.dispositions())} hint dispositions and bounded trace",
        },
        {
            "id": "R6_NO_CROSS_GENERATION_REPAIR_SPLICE",
            "requirement": "跨代次修复不能拼接不同分区状态",
            "passed": check("cross-generation repair frames are rejected"),
            "evidence": f"{incident.cluster.repair_manager.total_rejected_frames} rejected mixed frames",
        },
        {
            "id": "R7_RECOVERY_10S",
            "requirement": "故障恢复不超过 10 秒",
            "passed": recovery.within_deadline and recovery.model_cost_ms <= 10_000,
            "evidence": f"wall={recovery.elapsed_ms:.3f}ms model={recovery.model_cost_ms:.3f}ms deadline=10000ms",
        },
        {
            "id": "R8_THROUGHPUT_75PCT",
            "requirement": "写入吞吐保持基线 75%",
            "passed": bool(saturated["meets_throughput"]),
            "evidence": f"modeled throughput ratio={saturated['throughput_ratio']} >= 0.75",
        },
        {
            "id": "R9_P99_20PCT",
            "requirement": "P99 增加不超过 20%",
            "passed": bool(saturated["meets_p99"]),
            "evidence": f"modeled P99 increase={saturated['p99_increase_ratio']} <= 0.20",
        },
        {
            "id": "R10_MEMORY_HARD_CAPS",
            "requirement": "hint、待修复区间、token 所有权和重放队列内存有真实上限",
            "passed": check("hint, repair range, token ownership and replay queue stay"),
            "evidence": "Watermark items/bytes and CapacityExceeded admission control",
        },
        {
            "id": "R11_UNAFFECTED_RANGES",
            "requirement": "未受影响 token 范围正常读写",
            "passed": check("unaffected token ranges continue"),
            "evidence": "R3 reads and post-recovery write",
        },
        {
            "id": "R12_LEGACY_FAILURE_REPRODUCED",
            "requirement": "负对照复现原始四类故障",
            "passed": incident.legacy.reproduced,
            "evidence": incident.legacy.to_dict(),
        },
    ]
