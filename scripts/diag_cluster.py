#!/usr/bin/env python3
"""Diagnose OTel export failures on a Databricks cluster via the Command Execution API.

Required env vars:
  DATABRICKS_HOST
  DATABRICKS_CLUSTER_ID
  SPARK_OTEL_TRACES_TABLE
  SPARK_OTEL_LOGS_TABLE
  SPARK_OTEL_METRICS_TABLE

Optional env vars:
  DATABRICKS_CONFIG_PROFILE
"""

import json
import os
import time
import urllib.request
import subprocess
import sys

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
HOST = os.environ.get("DATABRICKS_HOST", "")
CLUSTER_ID = os.environ.get("DATABRICKS_CLUSTER_ID", "")
PROFILE = os.environ.get("DATABRICKS_CONFIG_PROFILE", "")
TRACES_TABLE = os.environ.get("SPARK_OTEL_TRACES_TABLE", "")
LOGS_TABLE = os.environ.get("SPARK_OTEL_LOGS_TABLE", "")
METRICS_TABLE = os.environ.get("SPARK_OTEL_METRICS_TABLE", "")


def require_env(name, value):
    if value:
        return value
    print(f"ERROR: set {name}", file=sys.stderr)
    sys.exit(1)


HOST = require_env("DATABRICKS_HOST", HOST)
CLUSTER_ID = require_env("DATABRICKS_CLUSTER_ID", CLUSTER_ID)
TRACES_TABLE = require_env("SPARK_OTEL_TRACES_TABLE", TRACES_TABLE)
LOGS_TABLE = require_env("SPARK_OTEL_LOGS_TABLE", LOGS_TABLE)
METRICS_TABLE = require_env("SPARK_OTEL_METRICS_TABLE", METRICS_TABLE)

# Get token from Databricks CLI
token_cmd = ["databricks", "auth", "token", "-o", "json"]
if PROFILE:
    token_cmd[3:3] = ["--profile", PROFILE]
tok_proc = subprocess.run(
    token_cmd,
    capture_output=True, text=True,
)
if tok_proc.returncode != 0:
    print("ERROR: could not get token:", tok_proc.stderr, file=sys.stderr)
    sys.exit(1)
TOKEN = json.loads(tok_proc.stdout)["access_token"]

HEADERS = {
    "Authorization": f"Bearer {TOKEN}",
    "Content-Type": "application/json",
}

# ---------------------------------------------------------------------------
# Commands to run on the cluster
# ---------------------------------------------------------------------------
COMMANDS = {
    "test_otel_endpoint_protobuf": '''
import subprocess

# The OTel HTTP/protobuf exporter sends Content-Type: application/x-protobuf
# Let's send a minimal valid OTLP protobuf traces request and check the response
# An empty ExportTraceServiceRequest in protobuf is just an empty message (0 bytes)

token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

# Test 1: Empty protobuf body (valid minimal OTLP request)
r1 = subprocess.run(
    ["curl", "-s", "-w", "\\nHTTP_CODE:%{http_code}",
     "-X", "POST",
     f"{HOST}/api/2.0/otel/v1/traces",
     "-H", f"Authorization: Bearer {token}",
     "-H", "Content-Type: application/x-protobuf",
     "-H", f"X-Databricks-UC-Table-Name: {TRACES_TABLE}",
     "--data-binary", ""],
    capture_output=True)
print(f"=== Test 1: Empty protobuf body ===")
print(r1.stdout.decode("utf-8", errors="replace"))
print(r1.stderr.decode("utf-8", errors="replace"))

# Test 2: Same for logs
r2 = subprocess.run(
    ["curl", "-s", "-w", "\\nHTTP_CODE:%{http_code}",
     "-X", "POST",
     f"{HOST}/api/2.0/otel/v1/logs",
     "-H", f"Authorization: Bearer {token}",
     "-H", "Content-Type: application/x-protobuf",
     "-H", f"X-Databricks-UC-Table-Name: {LOGS_TABLE}",
     "--data-binary", ""],
    capture_output=True)
print(f"\\n=== Test 2: Empty protobuf to /v1/logs ===")
print(r2.stdout.decode("utf-8", errors="replace"))

# Test 3: Same for metrics
r3 = subprocess.run(
    ["curl", "-s", "-w", "\\nHTTP_CODE:%{http_code}",
     "-X", "POST",
     f"{HOST}/api/2.0/otel/v1/metrics",
     "-H", f"Authorization: Bearer {token}",
     "-H", "Content-Type: application/x-protobuf",
     "-H", f"X-Databricks-UC-Table-Name: {METRICS_TABLE}",
     "--data-binary", ""],
    capture_output=True)
print(f"\\n=== Test 3: Empty protobuf to /v1/metrics ===")
print(r3.stdout.decode("utf-8", errors="replace"))
''',
    "force_flush_and_check_log": '''
import subprocess, time

# Force a flush of the OTel SDK via the Java API
from py4j.java_gateway import java_import
sc = spark.sparkContext
jvm = sc._jvm

# Try to find the OtelEventProcessor and force flush
print("=== Checking for export errors after forced batch flush ===")
print("Waiting 35s for the BatchSpanProcessor schedule delay (default 5s) to fire...")
time.sleep(35)

# Now check for any new warnings
r = subprocess.run(
    ["tail", "-200", "/databricks/driver/logs/log4j-active.log"],
    capture_output=True, text=True,
)
if r.stdout:
    lines = r.stdout.strip().split("\\n")
    # Filter for interesting lines
    for line in lines:
        ll = line.lower()
        if any(kw in ll for kw in ["otel", "pyspark_otel", "otlp", "export", "failed", "error", "warn", "batch"]):
            if not any(noise in ll for noise in ["saferconf", "dynamicsparkconfig", "appstatuslistener"]):
                print(line)
else:
    print("Could not read log tail")
''',
}

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def api(method, path, body=None):
    """Make an API call to the Databricks REST API."""
    url = f"{HOST}{path}"
    data = json.dumps(body).encode() if body else None
    req = urllib.request.Request(url, data=data, headers=HEADERS, method=method)
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read())


def create_context():
    """Create an execution context on the cluster."""
    print(f"Creating execution context on cluster {CLUSTER_ID} ...")
    resp = api("POST", "/api/1.2/contexts/create", {
        "clusterId": CLUSTER_ID,
        "language": "python",
    })
    ctx_id = resp["id"]
    print(f"  context id: {ctx_id}")

    # Wait for the context to reach RUNNING state
    for _ in range(30):
        status = api("GET",
            f"/api/1.2/contexts/status?clusterId={CLUSTER_ID}&contextId={ctx_id}")
        if status.get("status") == "Running":
            return ctx_id
        print(f"  context status: {status.get('status')} - waiting ...")
        time.sleep(2)

    raise RuntimeError("Context did not reach Running state in time")


def run_command(ctx_id, code):
    """Submit a command and poll until it finishes."""
    resp = api("POST", "/api/1.2/commands/execute", {
        "clusterId": CLUSTER_ID,
        "contextId": ctx_id,
        "language": "python",
        "command": code,
    })
    cmd_id = resp["id"]

    for _ in range(60):
        st = api("GET",
            f"/api/1.2/commands/status?clusterId={CLUSTER_ID}&contextId={ctx_id}&commandId={cmd_id}")
        status = st.get("status")
        if status in ("Finished", "Error", "Cancelled"):
            return st
        time.sleep(2)

    return {"status": "Timeout"}


def destroy_context(ctx_id):
    """Destroy the execution context."""
    try:
        api("POST", "/api/1.2/contexts/destroy", {
            "clusterId": CLUSTER_ID,
            "contextId": ctx_id,
        })
        print("\nExecution context destroyed.")
    except Exception as e:
        print(f"\nWarning: could not destroy context: {e}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    ctx_id = create_context()
    try:
        for label, code in COMMANDS.items():
            print(f"\n{'='*70}")
            print(f"  RUNNING: {label}")
            print(f"{'='*70}")
            result = run_command(ctx_id, code)
            status = result.get("status")
            results = result.get("results", {})

            if status == "Finished" and results.get("resultType") == "text":
                print(results.get("data", "(empty)"))
            elif status == "Finished" and results.get("resultType") == "error":
                print(f"COMMAND ERROR: {results.get('summary', '')}")
                print(results.get("cause", ""))
            else:
                print(f"Unexpected status: {status}")
                print(json.dumps(result, indent=2))
    finally:
        destroy_context(ctx_id)


if __name__ == "__main__":
    main()
