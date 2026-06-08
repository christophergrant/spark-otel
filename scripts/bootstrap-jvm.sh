#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

# ---------------------------------------------------------------------------
# Upstream pinning — update these when rebasing onto a new OTel Java release.
# ---------------------------------------------------------------------------
OTEL_JAVA_REPO="https://github.com/open-telemetry/opentelemetry-java.git"
OTEL_JAVA_COMMIT="a4e17712ddb9ccc413e92f09df1cd1c2c86b9618"  # v1.61.0
OTEL_JAVA_DIR="${REPO_ROOT}/third_party/opentelemetry-java"
PATCHES_DIR="${REPO_ROOT}/third_party/patches/opentelemetry-java"

# ---------------------------------------------------------------------------
# Resolve the OTel Java checkout (override via env var for CI caching).
# ---------------------------------------------------------------------------
resolve_otel_dir() {
  if [[ -n "${SPARK_OTEL_OTEL_JAVA_DIR:-}" ]]; then
    echo "${SPARK_OTEL_OTEL_JAVA_DIR}"
    return 0
  fi
  echo "${OTEL_JAVA_DIR}"
}

OTEL_DIR="$(resolve_otel_dir)"

is_git_checkout() {
  [[ -d "${OTEL_DIR}/.git" ]]
}

is_dirty_checkout() {
  [[ -n "$(git -C "${OTEL_DIR}" status --porcelain 2>/dev/null || true)" ]]
}

# ---------------------------------------------------------------------------
# Step 1: Clone upstream if missing, verify commit.
# ---------------------------------------------------------------------------
clone_and_checkout() {
  if [[ ! -d "${OTEL_DIR}/.git" ]]; then
    echo "Cloning opentelemetry-java (this may take a few minutes on first run)..."
    git clone --no-checkout "${OTEL_JAVA_REPO}" "${OTEL_DIR}"
  fi

  (
    cd "${OTEL_DIR}"
    local current
    current="$(git rev-parse HEAD 2>/dev/null || echo "")"
    if [[ "${current}" != "${OTEL_JAVA_COMMIT}" ]]; then
      echo "Checking out pinned commit ${OTEL_JAVA_COMMIT:0:12}..."
      git fetch origin
      git checkout "${OTEL_JAVA_COMMIT}"
    fi
  )
}

# ---------------------------------------------------------------------------
# Step 2: Apply patches and copy custom modules.
# ---------------------------------------------------------------------------
apply_patches() {
  (
    cd "${OTEL_DIR}"

    # Apply tracked-file modifications.
    if [[ -f "${PATCHES_DIR}/0001-add-zerobus-component-ids.patch" ]]; then
      if git apply --reverse --check "${PATCHES_DIR}/0001-add-zerobus-component-ids.patch" >/dev/null 2>&1; then
        echo "Patch already applied: 0001-add-zerobus-component-ids.patch"
      elif git apply --check "${PATCHES_DIR}/0001-add-zerobus-component-ids.patch" >/dev/null 2>&1; then
        echo "Applying patch: 0001-add-zerobus-component-ids.patch"
        git apply "${PATCHES_DIR}/0001-add-zerobus-component-ids.patch"
      else
        echo "Patch state for 0001-add-zerobus-component-ids.patch is not clean." >&2
        echo "Use a clean checkout of ${OTEL_JAVA_REPO} at ${OTEL_JAVA_COMMIT:0:12}, or point SPARK_OTEL_OTEL_JAVA_DIR at one." >&2
        exit 1
      fi
    fi

    # Copy custom modules (exporters/otlp/zerobus bridge exporter).
    if [[ -d "${PATCHES_DIR}/modules" ]]; then
      echo "Copying custom modules..."
      rsync -a "${PATCHES_DIR}/modules/" "${OTEL_DIR}/"
    fi
  )
}

# ---------------------------------------------------------------------------
# Step 3: Build.
# ---------------------------------------------------------------------------
EXPECTED_FILES=(
  "api/all/build/libs/opentelemetry-api-1.61.0-SNAPSHOT.jar"
  "common/build/libs/opentelemetry-common-1.61.0-SNAPSHOT.jar"
  "context/build/libs/opentelemetry-context-1.61.0-SNAPSHOT.jar"
  "sdk/all/build/libs/opentelemetry-sdk-1.61.0-SNAPSHOT.jar"
  "sdk/common/build/libs/opentelemetry-sdk-common-1.61.0-SNAPSHOT.jar"
  "sdk/logs/build/libs/opentelemetry-sdk-logs-1.61.0-SNAPSHOT.jar"
  "sdk/metrics/build/libs/opentelemetry-sdk-metrics-1.61.0-SNAPSHOT.jar"
  "sdk/trace/build/libs/opentelemetry-sdk-trace-1.61.0-SNAPSHOT.jar"
  "sdk/trace-shaded-deps/build/libs/opentelemetry-sdk-trace-shaded-deps-1.61.0-SNAPSHOT-all.jar"
  "sdk-extensions/autoconfigure-spi/build/libs/opentelemetry-sdk-extension-autoconfigure-spi-1.61.0-SNAPSHOT.jar"
  "exporters/common/build/libs/opentelemetry-exporter-common-1.61.0-SNAPSHOT.jar"
  "exporters/otlp/common/build/libs/opentelemetry-exporter-otlp-common-1.61.0-SNAPSHOT.jar"
  "exporters/otlp/all/build/libs/opentelemetry-exporter-otlp-1.61.0-SNAPSHOT.jar"
  "exporters/otlp/profiles/build/libs/opentelemetry-exporter-otlp-profiles-1.61.0-alpha-SNAPSHOT.jar"
  "exporters/otlp/zerobus/build/libs/opentelemetry-exporter-otlp-zerobus-1.61.0-alpha-SNAPSHOT.jar"
  "exporters/sender/okhttp/build/libs/opentelemetry-exporter-sender-okhttp-1.61.0-SNAPSHOT.jar"
  "sdk/testing/build/libs/opentelemetry-sdk-testing-1.61.0-SNAPSHOT.jar"
  "testing-internal/build/libs/opentelemetry-testing-internal-1.61.0-SNAPSHOT.jar"
)

missing_files() {
  local file
  for file in "${EXPECTED_FILES[@]}"; do
    if [[ ! -f "${OTEL_DIR}/${file}" ]]; then
      printf '%s\n' "${file}"
    fi
  done
}

load_missing() {
  MISSING=()
  while IFS= read -r line; do
    [[ -n "${line}" ]] || continue
    MISSING+=("${line}")
  done < <(missing_files)
}

build_fork() {
  if [[ "${1:-}" != "--force" ]]; then
    load_missing
    if [[ ${#MISSING[@]} -eq 0 ]]; then
      echo "OpenTelemetry fork artifacts already present in ${OTEL_DIR}"
      return 0
    fi
  fi

  echo "Building OpenTelemetry fork artifacts in ${OTEL_DIR}"
  (
    cd "${OTEL_DIR}"
    ./gradlew --no-daemon assemble
  )

  load_missing
  if [[ ${#MISSING[@]} -gt 0 ]]; then
    echo "Assemble did not produce all expected artifacts. Retrying with full Gradle build." >&2
    (
      cd "${OTEL_DIR}"
      ./gradlew --no-daemon build
    )
  fi

  load_missing
  if [[ ${#MISSING[@]} -gt 0 ]]; then
    echo "Missing fork artifacts after build:" >&2
    printf '  %s\n' "${MISSING[@]}" >&2
    exit 1
  fi

  echo "OpenTelemetry fork artifacts are ready"
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
if [[ ! -d "${OTEL_DIR}" ]]; then
  clone_and_checkout
  apply_patches
elif is_git_checkout && is_dirty_checkout; then
  echo "Using existing dirty OpenTelemetry checkout at ${OTEL_DIR} without resetting it."
  echo "If you want a reproducible clean bootstrap, point SPARK_OTEL_OTEL_JAVA_DIR at an empty or clean checkout."
else
  clone_and_checkout
  apply_patches
fi

build_fork "$@"
