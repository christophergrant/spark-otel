#!/usr/bin/env bash
set -euo pipefail

PREFIX="[pyspark-otel-classic-e2e]"
JAR_NAME="otel-spark-listener-assembly.jar"

SCRIPT_PATH="$(readlink -f "$0" 2>/dev/null || echo "$0")"
SCRIPT_DIR="$(cd -- "$(dirname -- "$SCRIPT_PATH")" && pwd)"
JAR_SOURCE="${OTEL_JAR_SOURCE:-${SCRIPT_DIR}/${JAR_NAME}}"

if [[ ! -f "$JAR_SOURCE" && "$JAR_SOURCE" == /Volumes/* && -f "/dbfs${JAR_SOURCE}" ]]; then
  JAR_SOURCE="/dbfs${JAR_SOURCE}"
fi

if [[ ! -f "$JAR_SOURCE" ]]; then
  echo "$PREFIX missing JVM listener JAR: $JAR_SOURCE" >&2
  exit 1
fi

mkdir -p /databricks/jars
cp "$JAR_SOURCE" "/databricks/jars/${JAR_NAME}"
chmod 0644 "/databricks/jars/${JAR_NAME}"
echo "$PREFIX installed ${JAR_NAME} from ${JAR_SOURCE}"
