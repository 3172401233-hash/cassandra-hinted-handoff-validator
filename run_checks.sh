#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q cassandra_hinted_handoff_validator tests
python3 -m unittest discover -s tests -v
python3 run_acceptance.py
