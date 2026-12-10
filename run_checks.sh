#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q cgroup_reclaim_handoff tests
python3 -m unittest discover -s tests -p 'test_*.py' -v

mkdir -p artifacts
python3 run_acceptance.py --output artifacts/cgroup-reclaim-handoff-report.json --strict
python3 -m cgroup_reclaim_handoff demo > artifacts/demo-summary.json

echo "All checks passed."
