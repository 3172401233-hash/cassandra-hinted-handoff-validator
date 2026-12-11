#!/usr/bin/env python3
"""Root-friendly acceptance entry point used by run_checks.sh."""

from cassandra_hinted_handoff_validator.cli import main

if __name__ == "__main__":
    raise SystemExit(main(["acceptance", "--output", "artifacts/cassandra-hinted-handoff-report.json", "--strict"]))
