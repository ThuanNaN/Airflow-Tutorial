#!/usr/bin/env bash
# Run the whole test suite inside the airflow-tutorial image.
# Needs Docker. Does not pull images; builds airflow-tutorial:3.4.0 from ./Dockerfile
# on first use (see tests/run_in_container.sh), which needs the base image apache/airflow:3.4.0.
# Usage: bash tests/smoke.sh
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v docker >/dev/null 2>&1; then
  echo "smoke.sh: docker not found. Install Docker and make sure it is running, then retry." >&2
  exit 1
fi
if ! docker info >/dev/null 2>&1; then
  echo "smoke.sh: docker is installed but the daemon is not reachable. Start Docker and retry." >&2
  exit 1
fi

tests/run_in_container.sh pytest -q tests
