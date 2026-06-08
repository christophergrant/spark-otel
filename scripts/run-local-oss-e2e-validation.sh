#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE_FILE="${SPARK_OTEL_LOCAL_COMPOSE_FILE:-${REPO_ROOT}/docker/local-otel/compose.yml}"
COMPOSE_DIR="$(cd "$(dirname "${COMPOSE_FILE}")" && pwd)"
COMPOSE_BASENAME="$(basename "${COMPOSE_FILE}")"
OTEL_ENDPOINT="${OTEL_ENDPOINT:-http://127.0.0.1:4318}"
EXPORT_FILE_DIR="${COMPOSE_DIR}/data/otelcol"
DEFAULT_PYTHON_BIN="${REPO_ROOT}/python/.venv/bin/python"
if [[ -x "${REPO_ROOT}/.venv-test/bin/python" ]]; then
  DEFAULT_PYTHON_BIN="${REPO_ROOT}/.venv-test/bin/python"
fi
PYTHON_BIN="${PYTHON_BIN:-${DEFAULT_PYTHON_BIN}}"

if [[ ! -x "${PYTHON_BIN}" ]]; then
  PYTHON_BIN="python"
fi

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
  sbt Test/compile
)

(
  cd "${REPO_ROOT}/python"
  SPARK_OTEL_RUN_LOCAL_OSS_E2E=1 \
    OTEL_ENDPOINT="${OTEL_ENDPOINT}" \
    SPARK_OTEL_LOCAL_EXPORT_DIR="${EXPORT_FILE_DIR}" \
    SPARK_OTEL_JVM_ASSEMBLY_JAR="${REPO_ROOT}/jvm/target/scala-2.13/otel-spark-listener-assembly.jar" \
    SPARK_OTEL_JVM_TEST_CLASSES="${REPO_ROOT}/jvm/target/scala-2.13/test-classes" \
    PYTHONPATH="${REPO_ROOT}/python${PYTHONPATH:+:${PYTHONPATH}}" \
    "${PYTHON_BIN}" -m pytest tests/test_local_oss_pyspark_jvm_e2e.py -v -m integration
)
