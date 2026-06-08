"""Python wheel workload for the pure-autostart release gate.

This entry point intentionally does not import pyspark_otel or opentelemetry.
The serverless startup companion wheel must install instrumentation before the
wheel entry point starts and instrument the Spark session created here.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time


def _snapshot(spark_session=None) -> dict[str, object]:
    startup_mod = sys.modules.get("pyspark_otel.startup")
    autostart_mod = sys.modules.get("pyspark_otel.autostart")
    auto_mod = sys.modules.get("pyspark_otel.auto")
    spark_sql = getattr(type(spark_session), "sql", None) if spark_session is not None else None
    return {
        "bootstrap_module_loaded": "databricks_serverless_otel_startup" in sys.modules,
        "startup_config_module_loaded": "databricks_serverless_otel_startup_config" in sys.modules,
        "startup_module_loaded": startup_mod is not None,
        "autostart_module_loaded": autostart_mod is not None,
        "auto_module_loaded": auto_mod is not None,
        "startup_installed": bool(getattr(getattr(startup_mod, "_state", None), "installed", False)),
        "autostart_enabled": bool(getattr(getattr(autostart_mod, "_state", None), "enabled", False)),
        "instrumented": bool(getattr(getattr(auto_mod, "_state", None), "instrumented", False)),
        "spark_sql_patched": bool(getattr(spark_sql, "_pyspark_otel_patched", False)),
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-id", default=f"manual_{int(time.time())}")
    return parser.parse_args()


def _require(condition: object, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def main() -> None:
    args = _parse_args()
    task_name = "pure_autostart_wheel"
    logger_name = f"spark_otel_release_gate.{task_name}"
    log_message = f"release gate {task_name} log {args.release_id}"
    sql_marker = f"release gate {task_name} sql {args.release_id}"

    startup_snapshot = _snapshot()
    _require(startup_snapshot["bootstrap_module_loaded"], "startup companion wheel was not imported")
    _require(startup_snapshot["startup_config_module_loaded"], "baked startup config module was not imported")
    _require(startup_snapshot["startup_installed"], "startup hooks were not installed")
    _require(startup_snapshot["autostart_enabled"], "autostart hooks were not enabled")

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    session_snapshot = _snapshot(spark)
    _require(session_snapshot["instrumented"], "Spark session was not instrumented automatically")
    _require(session_snapshot["spark_sql_patched"], "SparkSession.sql was not patched automatically")

    logging.getLogger(logger_name).warning(log_message)
    row = spark.sql(f"SELECT '{sql_marker}' AS marker").collect()[0]
    _require(row["marker"] == sql_marker, f"unexpected SQL marker: {row['marker']!r}")

    count_value = spark.sql("SELECT count(*) AS n FROM range(11)").collect()[0]["n"]
    _require(count_value == 11, f"unexpected count value: {count_value!r}")

    time.sleep(5)

    payload = {
        "task": task_name,
        "release_id": args.release_id,
        "logger_name": logger_name,
        "log_message": log_message,
        "sql_marker": sql_marker,
        "startup_snapshot": startup_snapshot,
        "session_snapshot": session_snapshot,
        "finished_snapshot": _snapshot(spark),
    }
    print(json.dumps(payload, sort_keys=True))


if __name__ == "__main__":
    main()
