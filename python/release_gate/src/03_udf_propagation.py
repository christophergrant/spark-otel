# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate trace-context propagation into Python UDF APIs on serverless."""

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
        emit_json_result,
        force_flush_all,
        get_spark_session,
        install_external_fanout,
        load_config,
    )

from pyspark_otel.auto import instrument, uninstrument
from pyspark_otel.context import traced_spark
from pyspark_otel.log_export import configure_log_export, unconfigure_log_export
from pyspark_otel.udf import trace_headers, traced_apply_in_arrow, traced_map_in_pandas, traced_pandas_udf

pd = __import__("pandas")
pa = __import__("pyarrow")


spark = get_spark_session(globals())


def _trace_id_from_span(span) -> str:
    return format(span.get_span_context().trace_id, "032x")


def _trace_id_from_traceparent(traceparent: str) -> str:
    parts = str(traceparent or "").split("-")
    if len(parts) == 4 and parts[0] == "00" and len(parts[1]) == 32 and len(parts[2]) == 16:
        return parts[1]
    return ""


def _require(condition: object, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def _assert_expected_trace(values, expected_trace_id, api_name):
    observed = {_trace_id_from_traceparent(value) for value in values}
    observed.discard("")
    _require(expected_trace_id in observed, (
        f"{api_name} did not receive the expected trace id. "
        f"expected_trace_id={expected_trace_id}, observed_trace_ids={sorted(observed)}, "
        f"observed_traceparents={sorted(values)}"
    ))


config = load_config(dbutils=globals().get("dbutils"))
markers = build_markers(config, "udf_propagation")
start_time = time.time()
otel_config = build_gate_otel_config(spark, config, service_name=markers.service_name)

handle = instrument(
    spark,
    config=otel_config,
    validation="raise",
)
configure_log_export(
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

pandas_expected_trace_id = ""
map_expected_trace_id = ""
arrow_expected_trace_id = ""
try:
    df = spark.createDataFrame([(1, 10), (1, 20), (2, 30)], ["id", "value"])

    @traced_pandas_udf("string", span_name="release.gate.udf.pandas")
    def tp_pandas_udf(col: pd.Series) -> pd.Series:
        tp = trace_headers().get("traceparent", "")
        return pd.Series([tp] * len(col))

    with traced_spark(spark, f"{markers.spark_trace_name}.pandas") as span:
        pandas_expected_trace_id = _trace_id_from_span(span)
        pandas_values = {r["tp"] for r in df.select(tp_pandas_udf("value").alias("tp")).distinct().collect()}
    _assert_expected_trace(pandas_values, pandas_expected_trace_id, "pandas_udf")

    def map_batches_impl(iterator):
        for pdf in iterator:
            tp = trace_headers().get("traceparent", "")
            out = pdf.copy()
            out["tp"] = tp
            yield out

    map_batches = traced_map_in_pandas(map_batches_impl, span_name="release.gate.udf.map_in_pandas")
    map_schema = "id long, value long, tp string"
    with traced_spark(spark, f"{markers.spark_trace_name}.map_in_pandas") as span:
        map_expected_trace_id = _trace_id_from_span(span)
        map_values = {
            r["tp"]
            for r in df.mapInPandas(map_batches, schema=map_schema).select("tp").distinct().collect()
        }
    _assert_expected_trace(map_values, map_expected_trace_id, "mapInPandas")

    grouped = df.groupBy("id")
    if not hasattr(grouped, "applyInArrow"):
        raise AssertionError("applyInArrow is not available in this runtime")

    def apply_arrow_impl(batch: pa.Table) -> pa.Table:
        tp = trace_headers().get("traceparent", "")
        return batch.append_column("tp", pa.array([tp] * batch.num_rows, type=pa.string()))

    apply_arrow = traced_apply_in_arrow(apply_arrow_impl, span_name="release.gate.udf.apply_in_arrow")
    arrow_schema = "id long, value long, tp string"
    with traced_spark(spark, f"{markers.spark_trace_name}.apply_in_arrow") as span:
        arrow_expected_trace_id = _trace_id_from_span(span)
        arrow_values = {
            r["tp"]
            for r in grouped.applyInArrow(apply_arrow, schema=arrow_schema).select("tp").distinct().collect()
        }
    _assert_expected_trace(arrow_values, arrow_expected_trace_id, "applyInArrow")

    tracer = trace.get_tracer("pyspark.otel.release_gate.udf")
    meter = metrics.get_meter("pyspark.otel.release_gate.udf")
    counter = meter.create_counter(markers.counter_name)

    with tracer.start_as_current_span(markers.trace_name):
        logging.getLogger(markers.logger_name).warning(markers.log_message)
        counter.add(1, {"release_id": config.release_id, "task": markers.task_name})
        with traced_spark(spark, markers.spark_trace_name):
            row = spark.sql("SELECT 'udf-ok' AS status").collect()[0]
            status = row["status"] if hasattr(row, "__getitem__") else "udf-ok"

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
        "expected_trace_ids": {
            "pandas_udf": pandas_expected_trace_id,
            "map_in_pandas": map_expected_trace_id,
            "apply_in_arrow": arrow_expected_trace_id,
        },
        "instrument_endpoint": handle.config.endpoint,
        "external_fanout": external_fanout,
    },
    dbutils=globals().get("dbutils"),
)
