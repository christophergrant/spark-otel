#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODES="${SPARK_OTEL_RELEASE_MODES:-local,classic,connect,serverless,sdp}"
DATABRICKS_PROFILE="${DATABRICKS_CONFIG_PROFILE:-DEFAULT}"
PYTHON_BIN="${PYTHON_BIN:-}"

if [[ -z "${PYTHON_BIN}" ]]; then
  if [[ -x "${ROOT_DIR}/.venv-test/bin/python" ]]; then
    PYTHON_BIN="${ROOT_DIR}/.venv-test/bin/python"
  else
    PYTHON_BIN="python"
  fi
fi

IFS=',' read -r -a REQUESTED_MODES <<< "${MODES}"

has_mode() {
  local needle="$1"
  local mode
  for mode in "${REQUESTED_MODES[@]}"; do
    mode="${mode//[[:space:]]/}"
    if [[ "${mode}" == "${needle}" || "${mode}" == "all" ]]; then
      return 0
    fi
  done
  return 1
}

require_databricks_catalog() {
  if [[ -z "${SPARK_OTEL_RELEASE_CATALOG:-}" ]]; then
    echo "Set SPARK_OTEL_RELEASE_CATALOG before running Databricks release gates." >&2
    exit 2
  fi
}

run_local_preflight() {
  make -C "${ROOT_DIR}" validate-local-oss-jvm
  make -C "${ROOT_DIR}" validate-local-oss-e2e
  make -C "${ROOT_DIR}" test-jvm
  PYTHONPATH="${ROOT_DIR}/python" "${PYTHON_BIN}" -m pytest \
    "${ROOT_DIR}/python/tests/test_local_integration.py" \
    -v -m integration
}

run_databricks_pytest_mode() {
  local mode="$1"
  "${PYTHON_BIN}" "${ROOT_DIR}/python/scripts/run_databricks_tests.py" \
    --profile "${DATABRICKS_PROFILE}" \
    --compute-mode "${mode}"
}

run_databricks_bundle_gates() {
  require_databricks_catalog

  local gates=()
  if has_mode "serverless"; then
    gates+=("serverless" "serverless-forked")
  fi
  if has_mode "serverless-pure-autostart" || has_mode "pure-autostart"; then
    gates+=("pure-autostart")
  fi
  if has_mode "sdp"; then
    gates+=("sdp")
  fi
  if [[ "${#gates[@]}" -eq 0 ]]; then
    return 0
  fi

  local joined_gates
  joined_gates="$(IFS=,; echo "${gates[*]}")"
  local args=(
    "${ROOT_DIR}/scripts/run_serverless_release_gate.py"
    --profile "${DATABRICKS_PROFILE}"
    --catalog "${SPARK_OTEL_RELEASE_CATALOG}"
    --schema-prefix "${SPARK_OTEL_RELEASE_SCHEMA_PREFIX:-otel_release_gate}"
    --artifact-schema "${SPARK_OTEL_RELEASE_ARTIFACT_SCHEMA:-otel_release_gate_artifacts}"
    --artifact-volume "${SPARK_OTEL_RELEASE_ARTIFACT_VOLUME:-wheels}"
    --gates "${joined_gates}"
  )

  if [[ -n "${SPARK_OTEL_RELEASE_ARTIFACT_CATALOG:-}" ]]; then
    args+=(--artifact-catalog "${SPARK_OTEL_RELEASE_ARTIFACT_CATALOG}")
  fi
  if [[ -n "${SPARK_OTEL_RELEASE_ID:-}" ]]; then
    args+=(--release-id "${SPARK_OTEL_RELEASE_ID}")
  fi
  if [[ "${SPARK_OTEL_RELEASE_CLEANUP_ON_SUCCESS:-false}" == "true" ]]; then
    args+=(--cleanup-on-success)
  fi
  if [[ "${SPARK_OTEL_RELEASE_SKIP_BUILD:-false}" == "true" ]]; then
    args+=(--skip-build)
  fi

  "${PYTHON_BIN}" "${args[@]}"
}

if has_mode "local"; then
  run_local_preflight
fi

if has_mode "classic"; then
  run_databricks_pytest_mode classic
fi

if has_mode "connect"; then
  run_databricks_pytest_mode connect
fi

if has_mode "serverless" || has_mode "serverless-pure-autostart" || has_mode "pure-autostart" || has_mode "sdp"; then
  run_databricks_bundle_gates
fi
