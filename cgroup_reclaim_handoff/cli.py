from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .acceptance import main as acceptance_main
from .scenario import run_acceptance_incident


def _demo() -> dict[str, Any]:
    result = run_acceptance_incident(ticks=60)
    report = result.report
    return {
        "passed": report["passed"],
        "recovery_time_seconds": report["recovery_time_seconds"],
        "final_pressure_state": report["final_pressure_state"],
        "unreclaimable_pages": report["unreclaimable_pages"],
        "invariant_violations": report["invariants"]["violations"],
        "checks": report["checks"],
        "metadata": report["metadata"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m cgroup_reclaim_handoff",
        description="Cgroup memory reclaim generation handoff validator CLI.",
    )
    subparsers = parser.add_subparsers(dest="command")

    demo = subparsers.add_parser("demo", help="Run the built-in incident and print a summary.")
    demo.add_argument("--output", help="Optional JSON output file.")

    report = subparsers.add_parser("report", help="Run full acceptance and write a JSON report.")
    report.add_argument("--output", default="artifacts/cgroup-reclaim-handoff-report.json")
    report.add_argument("--quick", action="store_true")
    report.add_argument("--strict", action="store_true")

    args = parser.parse_args(argv)
    if args.command == "report":
        return acceptance_main(
            ["--output", args.output, *(["--quick"] if args.quick else []), *(["--strict"] if args.strict else [])]
        )

    summary = _demo()
    text = json.dumps(summary, ensure_ascii=False, indent=2)
    if getattr(args, "output", None):
        from pathlib import Path

        Path(args.output).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
