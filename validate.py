#!/usr/bin/env python3
"""Command-line entry point for the NVMe-MI interleave acceptance validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from nvme_mi.acceptance import QUEUE_BUDGET_BYTES, RECOVERY_LIMIT_S, THROUGHPUT_FLOOR, run_acceptance


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(
        description="Validate exact NVMe-MI response binding, reset fencing, and SLA gates."
    )
    parser.add_argument("--quick", action="store_true", help="use smaller workloads")
    parser.add_argument("--seed", type=int, default=72925, help="deterministic RNG seed")
    parser.add_argument(
        "--report-path",
        default=str(root / "artifacts" / "nvme-mi-validation-report.json"),
        help="JSON report output path",
    )
    parser.add_argument(
        "--no-write-report",
        action="store_true",
        help="print the summary without writing the JSON report",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = run_acceptance(quick=args.quick, seed=args.seed)

    for check in report["checks"]:
        status = "PASS" if check["ok"] else "FAIL"
        detail = f" -- {check['detail']}" if check.get("detail") else ""
        print(f"[{status}] {check['name']}{detail}")

    report_path: str | None = None
    if not args.no_write_report:
        report_path = str(Path(args.report_path).resolve())
        path = Path(report_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    summary = {
        "passed": report["passed"],
        "quick": report["quick"],
        "seed": report["seed"],
        "gates": report["gates"],
        "throughput": report["throughput"],
        "recovery": report["recovery"],
        "memory": report["memory"],
        "report_path": report_path,
    }
    print("\n" + json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
