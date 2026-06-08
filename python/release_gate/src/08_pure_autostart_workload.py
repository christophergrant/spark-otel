# Databricks notebook source
"""Plain Serverless workload for the pure-autostart gate.

This notebook intentionally does not import pyspark_otel, opentelemetry, or any
release-gate helper. The startup companion wheel must install instrumentation
from Python startup before this workload runs.
"""

from __future__ import annotations

import json
import logging
import sys
import time

dbutils = globals().get("dbutils")
spark = globals()["spark"]


def _widget(name: str, default: str = "") -> str:
    try:
        return str(dbutils.widgets.get(name))
    except Exception:
        return default


def _snapshot() -> dict[str, object]:
    startup_mod = sys.modules.get("pyspark_otel.startup")
    autostart_mod = sys.modules.get("pyspark_otel.autostart")
    auto_mod = sys.modules.get("pyspark_otel.auto")
    return {
        "bootstrap_module_loaded": "databricks_serverless_otel_startup" in sys.modules,
        "startup_config_module_loaded": "databricks_serverless_otel_startup_config" in sys.modules,
        "startup_module_loaded": startup_mod is not None,
        "autostart_module_loaded": autostart_mod is not None,
        "auto_module_loaded": auto_mod is not None,
        "startup_installed": bool(getattr(getattr(startup_mod, "_state", None), "installed", False)),
        "autostart_enabled": bool(getattr(getattr(autostart_mod, "_state", None), "enabled", False)),
        "instrumented": bool(getattr(getattr(auto_mod, "_state", None), "instrumented", False)),
        "spark_sql_patched": bool(
            getattr(getattr(type(spark), "sql", None), "_pyspark_otel_patched", False)
        ),
    }


def _require(condition: object, message: str) -> None:
    if not condition:
        raise AssertionError(message)


release_id = _widget("release_id", f"manual_{int(time.time())}")
task_name = "pure_autostart"
logger_name = "spark_otel_release_gate.pure_autostart"
log_message = f"release gate {task_name} log {release_id}"
sql_marker = f"release gate {task_name} sql {release_id}"

startup_snapshot = _snapshot()
_require(startup_snapshot["bootstrap_module_loaded"], "startup companion wheel was not imported")
_require(startup_snapshot["startup_config_module_loaded"], "baked startup config module was not imported")
_require(startup_snapshot["startup_installed"], "startup hooks were not installed")
_require(startup_snapshot["autostart_enabled"], "autostart hooks were not enabled")
_require(startup_snapshot["instrumented"], "Spark session was not instrumented automatically")
_require(startup_snapshot["spark_sql_patched"], "SparkSession.sql was not patched automatically")

logging.getLogger(logger_name).warning(log_message)
row = spark.sql(f"SELECT '{sql_marker}' AS marker").collect()[0]
_require(row["marker"] == sql_marker, f"unexpected SQL marker: {row['marker']!r}")

count_value = spark.sql("SELECT count(*) AS n FROM range(5)").collect()[0]["n"]
_require(count_value == 5, f"unexpected count value: {count_value!r}")

# The companion config bakes a short metric export interval into the startup
# wheel. Sleep briefly so the automatic operation counter can flush before the
# verifier runs in a separate task.
time.sleep(5)

finished_snapshot = _snapshot()
payload = {
    "task": task_name,
    "release_id": release_id,
    "logger_name": logger_name,
    "log_message": log_message,
    "sql_marker": sql_marker,
    "startup_snapshot": startup_snapshot,
    "finished_snapshot": finished_snapshot,
}

try:
    dbutils.notebook.exit(json.dumps(payload, sort_keys=True))
except Exception:
    print(json.dumps(payload, sort_keys=True))
