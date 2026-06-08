# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate simplest Python setup paths against Databricks UC OTLP tables."""

from __future__ import annotations

import builtins
import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from opentelemetry import metrics, trace

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import (
        emit_json_result,
        force_flush_all,
        get_spark_session,
        load_config,
        sql_literal,
    )

from pyspark_otel import instrument, startup
from pyspark_otel.log_export import configure_log_export, unconfigure_log_export
from pyspark_otel.metric_export import configure_metric_export, unconfigure_metric_export
from pyspark_otel.model_serving import instrument_model_serving
from pyspark_otel.trace_export import configure_trace_export, unconfigure_trace_export


def _wait_for_query_count(spark, *, table: str, predicate_sql: str, timeout_seconds: float, poll_seconds: float) -> int:
    deadline = time.monotonic() + timeout_seconds
    last_count = 0
    query = f"SELECT COUNT(*) AS rows FROM {table} WHERE {predicate_sql}"
    while time.monotonic() < deadline:
        row = spark.sql(query).collect()[0]
        values = row.asDict() if hasattr(row, "asDict") else row
        last_count = int(values["rows"])
        if last_count > 0:
            return last_count
        time.sleep(poll_seconds)
    raise AssertionError(
        f"Telemetry marker did not persist: table={table} predicate={predicate_sql} count={last_count}"
    )


def _wait_for_checks_parallel(spark, config, checks: dict[str, tuple[str, str]]) -> dict[str, int]:
    def _wait(item):
        name, (table, predicate_sql) = item
        return name, _wait_for_query_count(
            spark,
            table=table,
            predicate_sql=predicate_sql,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
        )

    with ThreadPoolExecutor(max_workers=min(8, len(checks))) as executor:
        futures = [executor.submit(_wait, item) for item in checks.items()]
        return dict(future.result() for future in as_completed(futures))


spark = get_spark_session(globals())
config = load_config(dbutils=globals().get("dbutils"))
destination = f"{config.catalog}.{config.schema}"
run_id = config.release_id

instrument_span = f"simplest.instrument.{run_id}"
startup_span = f"simplest.startup.{run_id}"
direct_span = f"simplest.trace_export.{run_id}"
model_span = f"simplest.model_serving.{run_id}"
log_message = f"simplest log export {run_id}"
metric_name = f"simplest_metric_{run_id}"

handle = instrument(spark, destination=destination)
try:
    with trace.get_tracer("pyspark.otel.simplest.instrument").start_as_current_span(instrument_span):
        pass
    force_flush_all()
finally:
    handle.close()

previous_builtin_spark = getattr(builtins, "spark", None)
had_builtin_spark = hasattr(builtins, "spark")
builtins.spark = spark
try:
    startup.install(destination=destination)
    with trace.get_tracer("pyspark.otel.simplest.startup").start_as_current_span(startup_span):
        pass
    force_flush_all()
finally:
    startup.uninstall()
    if had_builtin_spark:
        builtins.spark = previous_builtin_spark
    else:
        builtins.__dict__.pop("spark", None)

configure_trace_export(spark, destination=destination)
try:
    with trace.get_tracer("pyspark.otel.simplest.trace_export").start_as_current_span(direct_span):
        pass
    force_flush_all()
finally:
    unconfigure_trace_export()

configure_log_export(spark, destination=destination)
try:
    logging.warning(log_message)
    force_flush_all()
finally:
    unconfigure_log_export()

configure_metric_export(spark, destination=destination)
try:
    counter = metrics.get_meter("pyspark.otel.simplest.metric_export").create_counter(metric_name)
    counter.add(1)
    force_flush_all()
finally:
    unconfigure_metric_export()

model_handle = instrument_model_serving(destination=destination)
try:
    with model_handle.tracer("pyspark.otel.simplest.model_serving").start_as_current_span(model_span):
        pass
    model_handle.force_flush()
finally:
    model_handle.shutdown()

checks = {
    "instrument_trace": (config.full_table_name("traces"), f"name = {sql_literal(instrument_span)}"),
    "startup_trace": (config.full_table_name("traces"), f"name = {sql_literal(startup_span)}"),
    "trace_export_trace": (config.full_table_name("traces"), f"name = {sql_literal(direct_span)}"),
    "log_export_log": (
        config.full_table_name("logs"),
        f"CAST(body AS STRING) LIKE {sql_literal('%' + log_message + '%')}",
    ),
    "metric_export_metric": (
        config.full_table_name("metrics"),
        f"name = {sql_literal(metric_name)} AND `sum`.value >= 1",
    ),
    "model_serving_trace": (config.full_table_name("traces"), f"name = {sql_literal(model_span)}"),
}
persisted = _wait_for_checks_parallel(spark, config, checks)

emit_json_result(
    {
        "task": "simplest_python_entrypoints",
        "release_id": run_id,
        "destination": destination,
        "resolved_traces_table": handle.config.tables.traces,
        "persisted": persisted,
    },
    dbutils=globals().get("dbutils"),
)
