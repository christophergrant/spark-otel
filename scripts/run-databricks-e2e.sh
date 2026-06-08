#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

exec python3 "${SCRIPT_DIR}/run_serverless_release_gate.py" \
  --profile "${DATABRICKS_CONFIG_PROFILE:-zerobus-sp}" \
  --catalog "${OTEL_TEST_CATALOG:-my_catalog}" \
  --schema "${OTEL_TEST_SCHEMA:-otel_simplest_e2e}" \
  --gates simplest \
  "$@"
