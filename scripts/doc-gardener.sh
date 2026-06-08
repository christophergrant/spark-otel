#!/usr/bin/env bash
#
# Doc gardener: validates that the harness documentation is consistent
# with the actual codebase. Run periodically or in CI.
#
# Usage: ./scripts/doc-gardener.sh
#
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DOCS="$REPO_ROOT/docs"
JVM_ROOT="$REPO_ROOT"
if [ -d "$REPO_ROOT/jvm/src/main/scala" ]; then
  JVM_ROOT="$REPO_ROOT/jvm"
fi
SCALA_SRC="$JVM_ROOT/src/main/scala/com/databrickslabs/otel/spark"
PROFILER_SCALA_SRC="$JVM_ROOT/profiler/src/main/scala"
PYTHON_SRC="$REPO_ROOT/python/pyspark_otel"
PASS=0
FAIL=0
WARN=0

ok()   { echo "  OK:   $1"; PASS=$((PASS + 1)); }
bad()  { echo "  FAIL: $1"; FAIL=$((FAIL + 1)); }
hint() { echo "  WARN: $1"; WARN=$((WARN + 1)); }

extract_source_keys() {
  grep -RhoE '"spark\.otel\.[A-Za-z0-9._*]+"' "$@" 2>/dev/null \
    | sed 's/^"//; s/"$//' \
    | sed 's/\.$/.*/' \
    | sort -u
}

extract_doc_keys() {
  grep -oE 'spark\.otel\.[A-Za-z0-9._*]+' "$1" 2>/dev/null | sort -u
}

echo "=== Doc Gardener ==="

# ── 1. Packages referenced in architecture.md exist ──────────────
echo ""
echo "--- Package existence ---"
for pkg in auth databricks executor trace task metrics host streaming diag connect; do
  if [ -d "$SCALA_SRC/$pkg" ]; then
    ok "Scala package $pkg/ exists"
  else
    hint "Package '$pkg' referenced in architecture.md but directory $SCALA_SRC/$pkg not found"
  fi
done

# ── 2. Key Scala files exist ─────────────────────────────────────
echo ""
echo "--- Key Scala files ---"
for f in OtelSparkListener.scala OtelEventProcessor.scala OtelSetup.scala ListenerConfig.scala; do
  if [ -f "$SCALA_SRC/$f" ]; then
    ok "$f exists"
  else
    bad "$f referenced in architecture.md but not found"
  fi
done

# ── 3. Key Python files exist ────────────────────────────────────
echo ""
echo "--- Key Python files ---"
for f in connect.py sdp.py auto.py context.py config.py udf.py profiler.py; do
  if [ -f "$PYTHON_SRC/$f" ]; then
    ok "Python $f exists"
  else
    hint "Python $f referenced in docs but not found"
  fi
done

# ── 4. Config key comprehensive sync ─────────────────────────────
echo ""
echo "--- Config key sync (runtime sources vs config-keys.md) ---"
CONFIG_DOC="$DOCS/references/config-keys.md"

if [ -d "$SCALA_SRC" ] && [ -f "$CONFIG_DOC" ]; then
  JVM_KEYS=$(extract_source_keys "$SCALA_SRC" "$PROFILER_SCALA_SRC")
  PYTHON_KEYS=$(extract_source_keys "$PYTHON_SRC")
  SOURCE_KEYS=$(printf '%s\n%s\n' "$JVM_KEYS" "$PYTHON_KEYS" | awk 'NF' | sort -u)
  DOC_KEYS=$(extract_doc_keys "$CONFIG_DOC")

  MISSING_IN_DOC=$(comm -23 <(echo "$SOURCE_KEYS") <(echo "$DOC_KEYS") || true)
  if [ -n "$MISSING_IN_DOC" ]; then
    for key in $MISSING_IN_DOC; do
      hint "Config key '$key' in runtime sources but not in config-keys.md"
    done
  else
    ok "All runtime config keys documented in config-keys.md"
  fi

  EXTRA_IN_DOC=$(comm -13 <(echo "$SOURCE_KEYS") <(echo "$DOC_KEYS") || true)
  if [ -n "$EXTRA_IN_DOC" ]; then
    for key in $EXTRA_IN_DOC; do
      if [ "$key" = "spark.otel.*" ]; then
        continue
      fi
      hint "Config key '$key' in config-keys.md but not found in runtime sources"
    done
  fi
else
  hint "Could not find runtime source directories or config-keys.md for sync check"
fi

# ── 5. Compute support matrix consistency ─────────────────────────
echo ""
echo "--- Compute support matrix ---"
COMPUTE_DOC="$DOCS/product-specs/compute-support.md"
if [ -f "$COMPUTE_DOC" ]; then
  # Verify key files referenced in compute-support.md exist
  for ref in OtelSparkListener OtelEventProcessor OtelSetup connect.py sdp.py auto.py; do
    if grep -q "$ref" "$COMPUTE_DOC" 2>/dev/null; then
      # Find the actual file
      found=false
      if echo "$ref" | grep -q "\.py$"; then
        [ -f "$PYTHON_SRC/$ref" ] && found=true
      else
        [ -f "$SCALA_SRC/${ref}.scala" ] && found=true
      fi
      if [ "$found" = true ]; then
        ok "compute-support.md reference '$ref' exists"
      else
        hint "compute-support.md references '$ref' but file not found"
      fi
    fi
  done
else
  hint "compute-support.md not found"
fi

# ── 7. AGENTS.md doc map links ────────────────────────────────────
echo ""
echo "--- AGENTS.md doc map links ---"
AGENTS="$REPO_ROOT/AGENTS.md"
if [ -f "$AGENTS" ]; then
  # Extract markdown link targets: [text](docs/...)
  links=$(grep -oE '\]\(docs/[^)]+\)' "$AGENTS" | sed 's/^](//;s/)$//' || true)
  for link in $links; do
    if [ -e "$REPO_ROOT/$link" ]; then
      ok "AGENTS.md link '$link' exists"
    else
      bad "AGENTS.md link '$link' is broken"
    fi
  done
fi

# ── 8. Cross-runtime parity doc exists ────────────────────────────
echo ""
echo "--- Cross-runtime parity ---"
PARITY_DOC="$DOCS/product-specs/cross-runtime-parity.md"
if [ -f "$PARITY_DOC" ]; then
  ok "cross-runtime-parity.md exists"
else
  hint "cross-runtime-parity.md not found (recommended for cross-runtime tracking)"
fi

# ── Summary ───────────────────────────────────────────────────────
echo ""
echo "=== Doc Gardener Summary ==="
echo "  Passed:   $PASS"
echo "  Failed:   $FAIL"
echo "  Warnings: $WARN"

if [ "$FAIL" -gt 0 ]; then
  echo ""
  echo "Doc gardener: $FAIL issues found"
  exit 1
else
  echo ""
  echo "Doc gardener: all checks passed (with $WARN warnings)"
  exit 0
fi
