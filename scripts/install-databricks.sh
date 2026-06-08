#!/bin/bash
set -euo pipefail

# ============================================================================
# spark-otel: Databricks init script
#
# Installs the JVM listener JAR and Python SDK wheel, and registers the
# Spark listeners automatically via /databricks/driver/conf/.
#
# STEP 1: Upload this script + artifacts to a UC Volume
# STEP 2: Add this as a cluster init script
# STEP 3: Set Spark config on the cluster for exporter/auth (see quickstart)
#
# The listener class names are injected by this script. Users do not need
# to set spark.extraListeners or spark.sql.queryExecutionListeners manually.
#
# OPTIONAL ENV VARS:
#
#   OTEL_JAR_SOURCE         Path/URL to JAR (default: UC Volume co-located with this script)
#   OTEL_WHEEL_SOURCE       Path/URL to wheel (default: matching UC Volume wheel)
#   OTEL_JAR_SHA256         Optional SHA-256 checksum for the JAR
#   OTEL_WHEEL_SHA256       Optional SHA-256 checksum for the wheel
#   OTEL_SKIP_PYTHON        true to skip wheel install (default: false)
#   OTEL_VERSION            Release version (default: 0.1.0)
#   OTEL_FAIL_FAST          true to fail cluster init when artifacts cannot be installed
#   OTEL_DATABRICKS_ROOT    Test-only override for /databricks
#   PYSPARK_OTEL_AUTH_MODE   Set to native to use the Databricks runtime token for OTLP auth
#   PYSPARK_OTEL_AUTH_TOKEN  Static bearer token for OTLP auth
#   PYSPARK_OTEL_AUTH_CLIENT_ID OAuth client ID for OTLP auth
#   PYSPARK_OTEL_AUTH_CLIENT_SECRET OAuth client secret for OTLP auth
#
# ============================================================================

PREFIX="[spark-otel]"
RELEASE_VERSION="${OTEL_VERSION:-0.1.0}"

JAR_NAME="otel-spark-listener-assembly.jar"
WHEEL_NAME="pyspark_otel-${RELEASE_VERSION}-py3-none-any.whl"

SCRIPT_PATH="$(readlink -f "$0" 2>/dev/null || echo "$0")"
SCRIPT_DIR="$(cd "$(dirname "$SCRIPT_PATH")" && pwd)"

DATABRICKS_ROOT="${OTEL_DATABRICKS_ROOT:-/databricks}"
JAR_DIR="${DATABRICKS_ROOT}/jars"
CONF_DIR="${DATABRICKS_ROOT}/driver/conf"
DST_JAR="${JAR_DIR}/${JAR_NAME}"
CONF_FILE="${CONF_DIR}/spark-otel-listeners.conf"
TOKEN_FILE="${PYSPARK_OTEL_RUNTIME_TOKEN_FILE:-/var/lib/databricks/secrets/.databricks-token}"

JAR_SOURCE="${OTEL_JAR_SOURCE:-${SCRIPT_DIR}/${JAR_NAME}}"
WHEEL_SOURCE="${OTEL_WHEEL_SOURCE:-${SCRIPT_DIR}/${WHEEL_NAME}}"

if [[ -z "${OTEL_WHEEL_SOURCE:-}" && ! -f "$WHEEL_SOURCE" ]]; then
  CANDIDATE_WHEEL="$(find "$SCRIPT_DIR" -maxdepth 1 -type f -name 'pyspark_otel-*.whl' | sort | tail -n 1 || true)"
  if [[ -n "$CANDIDATE_WHEEL" ]]; then
    WHEEL_SOURCE="$CANDIDATE_WHEEL"
  fi
fi

echo "$PREFIX Installing v${RELEASE_VERSION}"

is_true() {
  case "$(printf '%s' "${1:-}" | tr '[:upper:]' '[:lower:]')" in
    1|true|yes|y) return 0 ;;
    *) return 1 ;;
  esac
}

fail_or_warn() {
  local message="$1"
  if is_true "${OTEL_FAIL_FAST:-false}" || is_true "${SPARK_OTEL_FAIL_FAST:-false}"; then
    echo "$PREFIX ERROR: ${message}" >&2
    exit 1
  fi
  echo "$PREFIX WARNING: ${message}" >&2
  return 1
}

verify_sha256() {
  local path="$1"
  local expected="$2"
  local label="$3"
  if [[ -z "$expected" ]]; then
    return 0
  fi
  if ! command -v sha256sum >/dev/null 2>&1; then
    fail_or_warn "sha256sum is not available; cannot verify ${label}"
    return 1
  fi
  local actual
  actual="$(sha256sum "$path" | awk '{print $1}')"
  if [[ "${actual,,}" != "${expected,,}" ]]; then
    fail_or_warn "${label} checksum mismatch: expected ${expected}, got ${actual}"
    return 1
  fi
}

curl_download() {
  local url="$1"
  local output="$2"
  local opts=(-fsSL -o "$output")
  [[ -n "${GITHUB_TOKEN:-}" ]] && opts+=(-H "Authorization: token ${GITHUB_TOKEN}")
  curl "${opts[@]}" "$url"
}

install_jar() {
  mkdir -p "$JAR_DIR"
  if [[ -f "$JAR_SOURCE" ]]; then
    verify_sha256 "$JAR_SOURCE" "${OTEL_JAR_SHA256:-}" "JAR" || return 1
    cp "$JAR_SOURCE" "$DST_JAR"
    echo "$PREFIX JAR installed from ${JAR_SOURCE}"
    return 0
  fi

  if [[ "$JAR_SOURCE" == http* ]]; then
    local tmp
    tmp="$(mktemp "${DST_JAR}.tmp.XXXXXX")"
    if curl_download "$JAR_SOURCE" "$tmp"; then
      verify_sha256 "$tmp" "${OTEL_JAR_SHA256:-}" "JAR" || {
        rm -f "$tmp"
        return 1
      }
      mv "$tmp" "$DST_JAR"
      echo "$PREFIX JAR downloaded from ${JAR_SOURCE}"
      return 0
    fi
    rm -f "$tmp"
    fail_or_warn "JAR download failed from ${JAR_SOURCE}; JVM listener will not be registered"
    return 1
  fi

  fail_or_warn "JAR not found at ${JAR_SOURCE}; JVM listener will not be registered"
  return 1
}

install_python_wheel() {
  if [[ -f "$WHEEL_SOURCE" ]]; then
    verify_sha256 "$WHEEL_SOURCE" "${OTEL_WHEEL_SHA256:-}" "Python wheel" || return 1
    if pip install -q --disable-pip-version-check "$WHEEL_SOURCE" 2>/dev/null; then
      echo "$PREFIX Python wheel installed from ${WHEEL_SOURCE}"
      return 0
    fi
    fail_or_warn "pip install failed for ${WHEEL_SOURCE}"
    return 1
  fi

  if [[ "$WHEEL_SOURCE" == http* ]]; then
    local tmp
    tmp="$(mktemp "/tmp/pyspark_otel.XXXXXX.whl")"
    if curl_download "$WHEEL_SOURCE" "$tmp"; then
      verify_sha256 "$tmp" "${OTEL_WHEEL_SHA256:-}" "Python wheel" || {
        rm -f "$tmp"
        return 1
      }
      if pip install -q --disable-pip-version-check "$tmp" 2>/dev/null; then
        rm -f "$tmp"
        echo "$PREFIX Python wheel downloaded and installed"
        return 0
      fi
    fi
    rm -f "$tmp"
    fail_or_warn "Python wheel download/install failed from ${WHEEL_SOURCE}"
    return 1
  fi

  fail_or_warn "Python wheel not found at ${WHEEL_SOURCE}; Python SDK will not be installed"
  return 1
}

TOKEN="$(cat "$TOKEN_FILE" 2>/dev/null || true)"
AUTH_MODE_VALUE="${PYSPARK_OTEL_AUTH_MODE:-}"
AUTH_TOKEN_VALUE="${PYSPARK_OTEL_AUTH_TOKEN:-}"
AUTH_CLIENT_ID_VALUE="${PYSPARK_OTEL_AUTH_CLIENT_ID:-}"
AUTH_CLIENT_SECRET_VALUE="${PYSPARK_OTEL_AUTH_CLIENT_SECRET:-}"
AUTH_TOKEN_SELECTED=false

if [[ "$AUTH_MODE_VALUE" == "native" && -n "$TOKEN" ]]; then
  AUTH_TOKEN_VALUE="$TOKEN"
  AUTH_CLIENT_ID_VALUE=""
  AUTH_CLIENT_SECRET_VALUE=""
  AUTH_TOKEN_SELECTED=true
elif [[ "$AUTH_MODE_VALUE" == "native" ]]; then
  echo "$PREFIX WARNING: PYSPARK_OTEL_AUTH_MODE=native but no Databricks runtime token was found" >&2
elif [[ -n "$AUTH_TOKEN_VALUE" ]]; then
  AUTH_CLIENT_ID_VALUE=""
  AUTH_CLIENT_SECRET_VALUE=""
  AUTH_TOKEN_SELECTED=true
fi

escape_hocon() {
  local value="$1"
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  printf '%s' "$value"
}

write_hocon_entry() {
  local key="$1"
  local value="$2"
  if [[ -n "$value" ]]; then
    printf '  "%s" = "%s"\n' "$key" "$(escape_hocon "$value")"
  fi
}

write_hocon_entry_allow_blank() {
  local key="$1"
  local value="$2"
  printf '  "%s" = "%s"\n' "$key" "$(escape_hocon "$value")"
}

write_listener_config() {
  mkdir -p "$CONF_DIR"
  local tmp
  tmp="$(mktemp "${CONF_FILE}.tmp.XXXXXX")"
  {
    cat <<'EOF'
[driver] {
  "spark.extraListeners" = "com.databrickslabs.otel.spark.OtelSparkListener"
  "spark.sql.queryExecutionListeners" = "com.databrickslabs.otel.spark.OtelQueryExecutionListener"
EOF
    write_hocon_entry "spark.otel.auth.token" "$AUTH_TOKEN_VALUE"
    if [[ "$AUTH_TOKEN_SELECTED" == "true" ]]; then
      write_hocon_entry_allow_blank "spark.otel.auth.client.id" " "
      write_hocon_entry_allow_blank "spark.otel.auth.client.secret" " "
    else
      write_hocon_entry "spark.otel.auth.client.id" "$AUTH_CLIENT_ID_VALUE"
      write_hocon_entry "spark.otel.auth.client.secret" "$AUTH_CLIENT_SECRET_VALUE"
    fi
    write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_AUTH_TOKEN" "$AUTH_TOKEN_VALUE"
    if [[ "$AUTH_TOKEN_SELECTED" != "true" ]]; then
      write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_AUTH_CLIENT_ID" "$AUTH_CLIENT_ID_VALUE"
      write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_AUTH_CLIENT_SECRET" "$AUTH_CLIENT_SECRET_VALUE"
    fi
    write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_AUTH_MODE" "$AUTH_MODE_VALUE"
    write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_AUTH_TOKEN_URL" "${PYSPARK_OTEL_AUTH_TOKEN_URL:-}"
    write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_AUTH_SCOPES" "${PYSPARK_OTEL_AUTH_SCOPES:-}"
    write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT" "${PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT:-}"
    write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_DATABRICKS_DESTINATION" "${PYSPARK_OTEL_DATABRICKS_DESTINATION:-}"
    write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_DATABRICKS_TRACES_TABLE" "${PYSPARK_OTEL_DATABRICKS_TRACES_TABLE:-}"
    write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_SERVICE_NAME" "${PYSPARK_OTEL_SERVICE_NAME:-}"
    write_hocon_entry "spark.executorEnv.PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL" "${PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL:-}"
    echo "}"
  } > "$tmp"
  mv "$tmp" "$CONF_FILE"
  echo "$PREFIX Listener config written to $CONF_FILE"
}

if install_jar; then
  write_listener_config
else
  echo "$PREFIX JVM listener registration skipped; Spark startup will continue without JVM OTel"
fi

if [[ "${OTEL_SKIP_PYTHON:-false}" != "true" ]]; then
  install_python_wheel || true
fi

echo "$PREFIX Done"
