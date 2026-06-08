#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE_FILE="${SPARK_OTEL_LOCAL_COMPOSE_FILE:-${REPO_ROOT}/docker/local-otel/compose.yml}"
COMPOSE_DIR="$(cd "$(dirname "${COMPOSE_FILE}")" && pwd)"
COMPOSE_BASENAME="$(basename "${COMPOSE_FILE}")"
OTEL_ENDPOINT="${OTEL_ENDPOINT:-http://127.0.0.1:4318}"
PERF_MAX_OVERHEAD_PCT="${SPARK_OTEL_PERF_MAX_OVERHEAD_PCT:-100}"
EXPORT_FILE_DIR="${COMPOSE_DIR}/data/otelcol"

if [[ -n "${SPARK_OTEL_COMPOSE_CMD:-}" ]]; then
  read -r -a COMPOSE_CMD <<<"${SPARK_OTEL_COMPOSE_CMD}"
elif command -v docker >/dev/null 2>&1; then
  COMPOSE_CMD=(docker compose)
elif command -v podman >/dev/null 2>&1; then
  COMPOSE_CMD=(podman compose)
else
  echo "No docker or podman command found. Install one, or set SPARK_OTEL_SKIP_STACK=1 with OTEL_ENDPOINT pointing at an existing collector." >&2
  exit 127
fi

compose() {
  (
    cd "${COMPOSE_DIR}"
    "${COMPOSE_CMD[@]}" -f "${COMPOSE_BASENAME}" "$@"
  )
}

ensure_container_runtime() {
  local runtime="${COMPOSE_CMD[0]}"
  if [[ "${runtime}" == "podman" ]]; then
    if ! podman info >/dev/null 2>&1; then
      podman machine start >/dev/null 2>&1 || true
    fi
    if ! podman info >/dev/null 2>&1; then
      podman system connection list >&2 || true
      echo "Podman is installed but not reachable. Start or repair the podman machine, or set SPARK_OTEL_SKIP_STACK=1 with OTEL_ENDPOINT pointing at an existing collector." >&2
      exit 125
    fi
  elif [[ "${runtime}" == "docker" ]]; then
    if ! docker info >/dev/null 2>&1; then
      echo "Docker is installed but not reachable. Start Docker, or set SPARK_OTEL_SKIP_STACK=1 with OTEL_ENDPOINT pointing at an existing collector." >&2
      exit 125
    fi
  fi
}

wait_for_otelcol() {
  local url="http://127.0.0.1:13133/"
  for _ in $(seq 1 60); do
    if curl -fsS "${url}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  compose logs otelcol >&2 || true
  echo "otelcol health endpoint did not become ready at ${url}" >&2
  exit 1
}

wait_for_export_pattern() {
  local pattern="$1"
  local label="$2"
  for _ in $(seq 1 60); do
    if [[ -d "${EXPORT_FILE_DIR}" ]] && grep -R -q "${pattern}" "${EXPORT_FILE_DIR}" 2>/dev/null; then
      echo "verified ${label}"
      return 0
    fi
    sleep 1
  done
  echo "Did not find ${label} (${pattern}) in ${EXPORT_FILE_DIR}" >&2
  compose logs otelcol >&2 || true
  exit 1
}

if [[ "${SPARK_OTEL_SKIP_STACK:-0}" != "1" ]]; then
  ensure_container_runtime
  compose down >/dev/null 2>&1 || true
  mkdir -p "${EXPORT_FILE_DIR}"
  rm -f "${EXPORT_FILE_DIR}"/spark-otel-otlp*.jsonl
  compose up -d
  trap 'compose down' EXIT
  wait_for_otelcol
fi

(
  cd "${REPO_ROOT}"
  make assembly-jvm
)

(
  cd "${REPO_ROOT}/jvm"
  SPARK_OTEL_RUN_LOCAL_OTLP_SMOKE=1 OTEL_ENDPOINT="${OTEL_ENDPOINT}" sbt "testOnly com.databrickslabs.otel.spark.LocalOssOtlpSmokeSuite"
  SPARK_OTEL_RUN_LOCAL_OTLP_SMOKE=1 \
    OTEL_ENDPOINT="${OTEL_ENDPOINT}" \
    SPARK_OTEL_LOCAL_EXPORT_DIR="${EXPORT_FILE_DIR}" \
    sbt "testOnly com.databrickslabs.otel.spark.LocalOssOtlpFidelitySuite"
  OTEL_ENDPOINT="${OTEL_ENDPOINT}" sbt "testOnly com.databrickslabs.otel.spark.OtelExportE2ESuite"
)

if [[ "${SPARK_OTEL_SKIP_STACK:-0}" != "1" ]]; then
  wait_for_export_pattern "spark-otel-local-oss-smoke" "local OSS service resource export"
  wait_for_export_pattern "spark.job.duration" "JVM Spark metrics export"
  wait_for_export_pattern "spark.task.duration" "JVM Spark task metrics export"
  wait_for_export_pattern "spark-otel-local-driver-log-" "natural driver log export"
  wait_for_export_pattern "spark-otel-local-executor-log-" "natural executor log export"
  wait_for_export_pattern "sql.query" "SQL trace export"
fi

(
  cd "${REPO_ROOT}/jvm"
  sbt "Test/runMain com.databrickslabs.otel.spark.LocalPerfBench --max-overhead-pct ${PERF_MAX_OVERHEAD_PCT}"
)
