# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate explicit serverless instrumentation and OTLP persistence."""

from __future__ import annotations

import logging
import time

from opentelemetry import metrics, trace

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import (
        assert_markers_persisted,
        build_gate_otel_config,
        build_markers,
        build_runtime_probe,
        emit_json_result,
        force_flush_all,
        get_spark_session,
        install_external_fanout,
        load_config,
    )

from pyspark_otel.auto import instrument, uninstrument
from pyspark_otel.context import traced_spark
from pyspark_otel.log_export import configure_log_export, unconfigure_log_export

spark = get_spark_session(globals())
config = load_config(dbutils=globals().get("dbutils"))
markers = build_markers(config, "manual_export")
start_time = time.time()
otel_config = build_gate_otel_config(spark, config, service_name=markers.service_name)

handle = instrument(
    spark,
    config=otel_config,
    validation="raise",
)
log_handle = configure_log_export(
    spark,
    config=otel_config,
    logger_name=markers.logger_name,
    validation="raise",
)
external_fanout = install_external_fanout(
    config=otel_config,
    external_endpoint=config.external_endpoint,
    external_protocol=config.external_protocol,
)

try:
    tracer = trace.get_tracer("pyspark.otel.release_gate.manual")
    meter = metrics.get_meter("pyspark.otel.release_gate.manual")
    counter = meter.create_counter(markers.counter_name)

    with tracer.start_as_current_span(markers.trace_name):
        logging.getLogger(markers.logger_name).warning(markers.log_message)
        counter.add(1, {"release_id": config.release_id, "task": markers.task_name})
        with traced_spark(spark, markers.spark_trace_name):
            row = spark.sql("SELECT 'ok' AS status").collect()[0]
            status = row["status"] if hasattr(row, "__getitem__") else "ok"

    force_flush_all()
    persisted = assert_markers_persisted(
        spark,
        config,
        markers,
        start_time_seconds=start_time,
        require_serverless_resource=True,
    )
finally:
    unconfigure_log_export()
    uninstrument(spark)

emit_json_result(
    {
        "task": markers.task_name,
        "release_id": config.release_id,
        "service_name": markers.service_name,
        "status": status,
        "persisted": persisted,
        "log_endpoint": log_handle.config.endpoint,
        "instrument_endpoint": handle.config.endpoint,
        "external_fanout": external_fanout,
        "runtime_probe": build_runtime_probe(spark, dbutils=globals().get("dbutils")),
    },
    dbutils=globals().get("dbutils"),
)
