#!/bin/bash
# Run the unit test suite. No MySQL, Raspberry Pi hardware, or network needed:
# hardware libraries are stubbed in tests/conftest.py and the DB is mocked.
# This script never installs packages; install requirements-dev.txt first.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

PYTHON="${PYTHON:-python3}"

if ! command -v "$PYTHON" >/dev/null 2>&1; then
    echo "error: Python interpreter not found: $PYTHON" >&2
    echo "Install Python 3.10+ or set PYTHON=/path/to/python." >&2
    exit 1
fi

# Check every dependency the tests import, not just pytest, so a half-set-up
# environment fails here with instructions instead of mid-collection.
if ! "$PYTHON" - <<'PYEOF' >/dev/null 2>&1
import pytest  # noqa: F401
import dotenv  # noqa: F401
import prometheus_client  # noqa: F401
import mysql.connector  # noqa: F401
PYEOF
then
    echo "error: test dependencies are missing for $PYTHON." >&2
    echo "Create a virtual environment and install them with:" >&2
    echo "    python3 -m venv venv" >&2
    echo "    ./venv/bin/pip install -r requirements-dev.txt" >&2
    echo "    PYTHON=./venv/bin/python ./tests/run_tests.sh" >&2
    exit 1
fi

echo "Running tests for Enviro+ Air HAT Logger (no hardware/MySQL/network)..."
# Extra arguments are passed through, e.g. ./tests/run_tests.sh -k queue -q
if [[ "$#" -gt 0 ]]; then
    exec "$PYTHON" -m pytest tests/ "$@"
else
    exec "$PYTHON" -m pytest tests/ -v --tb=short
fi
