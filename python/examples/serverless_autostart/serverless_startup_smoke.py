# Databricks notebook source
"""Smoke notebook for Databricks Serverless startup bootstrap."""

import json
import os
import sys


def _env_truthy(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _snapshot() -> dict[str, object]:
    startup_mod = sys.modules.get("pyspark_otel.startup")
    autostart_mod = sys.modules.get("pyspark_otel.autostart")
    auto_mod = sys.modules.get("pyspark_otel.auto")
    return {
        "bootstrap_module_loaded": "databricks_serverless_otel_startup" in sys.modules,
        "startup_module_loaded": startup_mod is not None,
        "autostart_module_loaded": autostart_mod is not None,
        "auto_module_loaded": auto_mod is not None,
        "startup_installed": bool(getattr(getattr(startup_mod, "_state", None), "installed", False)),
        "autostart_enabled": bool(getattr(getattr(autostart_mod, "_state", None), "enabled", False)),
        "instrumented": bool(getattr(getattr(auto_mod, "_state", None), "instrumented", False)),
        "spark_sql_patched": bool(getattr(getattr(type(spark), "sql", None), "_pyspark_otel_patched", False)) if "spark" in globals() else False,
        "spark_available": "spark" in globals(),
    }


result = {
    "kill_switch_env": os.getenv("PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED", ""),
    "kill_switch_active": _env_truthy("PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED"),
    "before_action": _snapshot(),
}

if "spark" in globals():
    row = spark.sql("SELECT 1 AS v").collect()[0]
    result["query_result"] = row["v"] if hasattr(row, "__getitem__") else row[0]
else:
    result["query_result"] = None

result["after_action"] = _snapshot()

payload = json.dumps(result, sort_keys=True)

try:
    dbutils.notebook.exit(payload)
except Exception:
    print(payload)
