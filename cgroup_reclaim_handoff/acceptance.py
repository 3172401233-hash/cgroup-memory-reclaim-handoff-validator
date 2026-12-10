from __future__ import annotations

import argparse
import json
import platform
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import ReclaimConfig
from .performance import benchmark_performance
from .scenario import run_acceptance_incident, run_chaos, run_unreclaimable_scenario


def run_acceptance(*, quick: bool = False) -> dict[str, Any]:
    config = ReclaimConfig()
    incident = run_acceptance_incident(
        seed=config.benchmark_seed,
        ticks=60 if quick else config.max_reclaim_ticks,
        config=config,
    )
    unreclaimable = run_unreclaimable_scenario()
    chaos = run_chaos(seed_count=4 if quick else 24)
    performance = benchmark_performance(config)

    contract_checks = {
        "incident_safety_and_sla": incident.report["passed"],
        "unreclaimable_pressure_bounded": unreclaimable["passed"],
        "randomized_chaos_invariants": chaos["passed"],
        "throughput_and_p99_contract": performance["passed"],
    }
    report = {
        "schema": "cgroup-memory-reclaim-handoff-acceptance/1",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "implementation": "stdlib-only deterministic reference validator",
        },
        "contracts": {
            "recovery_deadline_seconds": config.incident_deadline_seconds,
            "throughput_floor_ratio": config.throughput_floor_ratio,
            "p99_increase_ceiling_ratio": config.p99_increase_ceiling_ratio,
            "zero_cross_group_reclaim": True,
            "zero_duplicate_billing_charges": True,
            "zero_protected_service_oom": True,
            "hard_metadata_caps": True,
        },
        "checks": contract_checks,
        "passed": all(contract_checks.values()),
        "incident": incident.report,
        "unreclaimable_scenario": unreclaimable,
        "chaos": chaos,
        "performance": performance,
    }
    return report


def write_report(report: dict[str, Any], output: str | Path | None) -> Path | None:
    if output is None:
        return None
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cgroup-reclaim-handoff-acceptance",
        description="Run deterministic cgroup reclaim handoff acceptance checks.",
    )
    parser.add_argument("--output", default="artifacts/cgroup-reclaim-handoff-report.json")
    parser.add_argument("--quick", action="store_true", help="Run fewer chaos seeds and ticks.")
    parser.add_argument("--strict", action="store_true", help="Exit non-zero when any contract fails.")
    args = parser.parse_args(argv)

    report = run_acceptance(quick=args.quick)
    output_path = write_report(report, args.output)
    incident = report["incident"]
    performance = report["performance"]
    print(json.dumps(
        {
            "passed": report["passed"],
            "output": str(output_path) if output_path else None,
            "recovery_time_seconds": incident["recovery_time_seconds"],
            "throughput_ratio": performance["throughput_ratio"],
            "p99_ratio": performance["p99_ratio"],
            "chaos_passed": report["chaos"]["passed"],
            "unreclaimable_passed": report["unreclaimable_scenario"]["passed"],
            "checks": report["checks"],
        },
        ensure_ascii=False,
        indent=2,
    ))
    if args.strict and not report["passed"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
