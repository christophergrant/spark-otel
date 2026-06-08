#!/usr/bin/env python3
"""Run Spark SQL queries on a Databricks cluster to generate and verify OTel traces/logs.

Required env vars:
  DATABRICKS_HOST
  DATABRICKS_CLUSTER_ID
  SPARK_OTEL_TRACES_TABLE
  SPARK_OTEL_LOGS_TABLE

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


def require_env(name, value):
    if value:
        return value
    print(f"ERROR: set {name}", file=sys.stderr)
    sys.exit(1)


HOST = require_env("DATABRICKS_HOST", HOST)
CLUSTER_ID = require_env("DATABRICKS_CLUSTER_ID", CLUSTER_ID)
TRACES_TABLE = require_env("SPARK_OTEL_TRACES_TABLE", TRACES_TABLE)
LOGS_TABLE = require_env("SPARK_OTEL_LOGS_TABLE", LOGS_TABLE)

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
# Steps to run (in order)
# ---------------------------------------------------------------------------
STEPS = [
    {
        "label": "1. Generate traces: SELECT count(*) FROM range(10000000)",
        "language": "python",
        "code": 'print(spark.sql("SELECT count(*) FROM range(10000000)").collect())',
    },
    {
        "label": "2. Second query: SELECT 1 + 1",
        "language": "python",
        "code": 'print(spark.sql("SELECT 1 + 1").collect())',
    },
    {
        "label": "3. Sleep 30s for OTel export batch flush",
        "language": "python",
        "code": """
import time
print("Sleeping 30 seconds for OTel batch flush ...")
time.sleep(30)
print("Done.")
""",
    },
    {
        "label": "4. Check export errors in log4j-active.log (last 3000 chars)",
        "language": "python",
        "code": r'''
import subprocess

r = subprocess.run(
    ["tail", "-c", "3000", "/databricks/driver/logs/log4j-active.log"],
    capture_output=True, text=True,
)
if r.returncode != 0:
    print(f"tail failed: {r.stderr}")
else:
    text = r.stdout
    keywords = ["Failed to export", "HttpExporter", "404", "error"]
    lines = text.split("\n")
    matched = [l for l in lines if any(kw.lower() in l.lower() for kw in keywords)]
    if matched:
        print(f"Found {len(matched)} matching line(s):")
        for l in matched:
            print(l)
    else:
        print("No export errors found in last 3000 chars of log4j-active.log")
''',
    },
    {
        "label": "5. Count trace rows in configured traces table",
        "language": "python",
        "code": f'print(spark.sql("SELECT count(*) FROM {TRACES_TABLE}").collect())',
    },
    {
        "label": "6. Count log rows in configured logs table",
        "language": "python",
        "code": f'print(spark.sql("SELECT count(*) FROM {LOGS_TABLE}").collect())',
    },
]

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def api(method, path, body=None):
    """Make an API call to the Databricks REST API."""
    url = f"{HOST}{path}"
    data = json.dumps(body).encode() if body else None
    req = urllib.request.Request(url, data=data, headers=HEADERS, method=method)
    with urllib.request.urlopen(req, timeout=120) as resp:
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
            print("  context is Running.")
            return ctx_id
        print(f"  context status: {status.get('status')} - waiting ...")
        time.sleep(2)

    raise RuntimeError("Context did not reach Running state in time")


def run_command(ctx_id, code, language="python"):
    """Submit a command and poll until it finishes."""
    resp = api("POST", "/api/1.2/commands/execute", {
        "clusterId": CLUSTER_ID,
        "contextId": ctx_id,
        "language": language,
        "command": code,
    })
    cmd_id = resp["id"]

    for _ in range(120):  # up to 4 minutes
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
        for step in STEPS:
            label = step["label"]
            code = step["code"]
            language = step.get("language", "python")

            print(f"\n{'='*70}")
            print(f"  {label}")
            print(f"{'='*70}")

            result = run_command(ctx_id, code, language)
            status = result.get("status")
            results = result.get("results", {})

            if status == "Finished" and results.get("resultType") == "text":
                print(results.get("data", "(empty)"))
            elif status == "Finished" and results.get("resultType") == "error":
                print(f"COMMAND ERROR: {results.get('summary', '')}")
                cause = results.get("cause", "")
                if cause:
                    print(cause[:2000])
            else:
                print(f"Unexpected status: {status}")
                print(json.dumps(result, indent=2)[:3000])
    finally:
        destroy_context(ctx_id)


if __name__ == "__main__":
    main()
