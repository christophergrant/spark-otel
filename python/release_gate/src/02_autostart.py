# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate the Databricks Serverless startup companion without explicit user-code instrumentation."""

from __future__ import annotations

import json
import logging
import os
import sys
import time

from opentelemetry import metrics, trace

try:
    emit_json_result
except NameError:
    import pathlib

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import (
        assert_markers_persisted,
        build_gate_otel_config,
        build_markers,
        emit_json_result,
        force_flush_all,
        get_spark_session,
        install_external_fanout,
        load_config,
    )

from pyspark_otel.context import traced_spark
from pyspark_otel.log_export import configure_log_export, unconfigure_log_export
from pyspark_otel.metric_export import configure_metric_export, unconfigure_metric_export
from pyspark_otel.trace_export import configure_trace_export, unconfigure_trace_export

spark = get_spark_session(globals())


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
        "spark_sql_patched": bool(
            getattr(getattr(type(spark), "sql", None), "_pyspark_otel_patched", False)
        ),
    }


def _require(condition: object, message: str) -> None:
    if not condition:
        raise AssertionError(message)


pre_import_snapshot = _snapshot()
_require(pre_import_snapshot["bootstrap_module_loaded"], "startup companion wheel was not imported")
_require(pre_import_snapshot["startup_installed"], "startup hooks were not installed")
_require(not _env_truthy("PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED"), "startup kill switch is active")

query_row = spark.sql("SELECT 7 AS startup_value").collect()[0]
query_value = query_row["startup_value"] if hasattr(query_row, "__getitem__") else 7
post_query_snapshot = _snapshot()
_require(query_value == 7, f"unexpected serverless startup query result: {query_value!r}")
_require(post_query_snapshot["spark_sql_patched"], "SparkSession.sql was not patched by the startup path")

config = load_config(dbutils=globals().get("dbutils"))
markers = build_markers(config, "autostart")
start_time = time.time()
otel_config = build_gate_otel_config(spark, config, service_name=markers.service_name)

handle = configure_trace_export(spark, config=otel_config, validation="raise")
configure_log_export(
    spark,
    config=otel_config,
    logger_name=markers.logger_name,
    level=logging.INFO,
    validation="off",
)
configure_metric_export(
    spark,
    config=otel_config,
    export_interval_millis=250,
    validation="off",
)
external_fanout = install_external_fanout(
    config=otel_config,
    external_endpoint=config.external_endpoint,
    external_protocol=config.external_protocol,
)

try:
    tracer = trace.get_tracer("pyspark.otel.release_gate.autostart")
    meter = metrics.get_meter("pyspark.otel.release_gate.autostart")
    counter = meter.create_counter(markers.counter_name)

    with tracer.start_as_current_span(markers.trace_name):
        logging.getLogger(markers.logger_name).warning(markers.log_message)
        counter.add(1, {"release_id": config.release_id, "task": markers.task_name})
        with traced_spark(spark, markers.spark_trace_name):
            row = spark.sql("SELECT 'autostart-ok' AS status").collect()[0]
            status = row["status"] if hasattr(row, "__getitem__") else "autostart-ok"

    force_flush_all()
    persisted = assert_markers_persisted(
        spark,
        config,
        markers,
        start_time_seconds=start_time,
        require_serverless_resource=True,
    )
finally:
    unconfigure_metric_export()
    unconfigure_log_export()
    unconfigure_trace_export()

emit_json_result(
    {
        "task": markers.task_name,
        "release_id": config.release_id,
        "service_name": markers.service_name,
        "status": status,
        "startup_snapshot_before_query": pre_import_snapshot,
        "startup_snapshot_after_query": post_query_snapshot,
        "persisted": persisted,
        "endpoint": handle.config.endpoint,
        "external_fanout": external_fanout,
        "payload_preview": json.dumps(post_query_snapshot, sort_keys=True),
    },
    dbutils=globals().get("dbutils"),
)
