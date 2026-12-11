"""Command-line entry point."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from .acceptance import DEFAULT_REPORT_PATH, run_acceptance
from .chaos import run_chaos_suite
from .performance import run_modeled_benchmark
from .scenario import run_incident


def _print_summary(report: dict) -> None:
    print(f"PASS={report['acceptance_passed']}")
    print(f"checks={report['validation']['summary']['passed_count']}/"
          f"{report['validation']['summary']['check_count']}")
    recovery = report["recovery"]
    print(
        f"recovery_wall_ms={recovery['elapsed_ms']:.3f} "
        f"within_10s={recovery['within_deadline']} "
        f"remaining_hints={recovery['remaining_active_hints']} "
        f"remaining_replay={recovery['remaining_replay_queue']}"
    )
    perf = report["performance"]["saturated_fault_window"]
    print(
        f"throughput_ratio={perf['throughput_ratio']:.4f} "
        f"p99_increase={perf['p99_increase_ratio']:.4f} "
        f"budget_pass={perf['passed']}"
    )
    print("requirements:")
    for item in report["requirements"]:
        print(f"  [{'PASS' if item['passed'] else 'FAIL'}] {item['id']} {item['requirement']}")


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Cassandra hinted handoff generation-fence validator")
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run deterministic incident and write JSON report")
    acceptance.add_argument("--output", default=str(DEFAULT_REPORT_PATH), help="report output path")
    acceptance.add_argument("--strict", action="store_true", help="exit non-zero if any requirement fails")

    demo = subparsers.add_parser("demo", help="run the incident and print a concise summary")
    demo.add_argument("--output", default=None, help="optional JSON report path")

    benchmark = subparsers.add_parser("benchmark", help="print deterministic performance budget results")
    benchmark.add_argument("--output", default=None, help="optional JSON output path")

    chaos = subparsers.add_parser("chaos", help="run deterministic randomized interleavings")
    chaos.add_argument("--seed", type=int, default=20261212)
    chaos.add_argument("--steps", type=int, default=120)
    chaos.add_argument("--output", default=None, help="optional JSON output path")

    args = parser.parse_args(argv)

    if args.command == "acceptance":
        result = run_acceptance(args.output, strict=args.strict)
        _print_summary(result.report)
        print(f"report={result.output_path}")
        return 0 if result.passed else 1

    if args.command == "demo":
        incident = run_incident()
        report = incident.to_dict()
        report["uid"] = "81430"
        from .acceptance import build_requirement_matrix
        report["requirements"] = build_requirement_matrix(incident)
        report["acceptance_passed"] = incident.passed and all(item["passed"] for item in report["requirements"])
        _print_summary(report)
        if args.output:
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
            print(f"report={path}")
        return 0 if report["acceptance_passed"] else 1

    if args.command == "benchmark":
        benchmark_report = run_modeled_benchmark()
        text = json.dumps(benchmark_report, ensure_ascii=False, indent=2)
        if args.output:
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text + "\n", encoding="utf-8")
            print(f"benchmark={path}")
        else:
            print(text)
        return 0 if benchmark_report["passed"] else 1

    if args.command == "chaos":
        chaos_report = run_chaos_suite(seeds=(args.seed,), steps=args.steps)
        report = chaos_report["reports"][0]
        text = json.dumps(report, ensure_ascii=False, indent=2)
        if args.output:
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text + "\n", encoding="utf-8")
            print(f"chaos={path}")
        else:
            print(text)
        return 0 if chaos_report["passed"] else 1

    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
