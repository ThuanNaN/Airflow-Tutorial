#!/usr/bin/env bash
# Run a command inside the airflow-tutorial image with the repo mounted.
# Usage: tests/run_in_container.sh <cmd...>
set -euo pipefail
IMAGE=airflow-tutorial:3.4.0
REPO="$(cd "$(dirname "$0")/.." && pwd)"

if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  docker build -q -t "$IMAGE" "$REPO" >/dev/null
fi

exec docker run --rm \
  -v "$REPO:/opt/airflow/repo" \
  -w /opt/airflow/repo \
  -e AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/repo/dags \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow.db \
  -e PYTHONDONTWRITEBYTECODE=1 \
  --entrypoint bash "$IMAGE" -c 'log=$(mktemp); airflow db migrate >"$log" 2>&1 || { cat "$log" >&2; exit 1; }; exec "$@"' _ "$@"
