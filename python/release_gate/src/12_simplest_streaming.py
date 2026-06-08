# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate simplest Structured Streaming setup against Databricks UC OTLP tables."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor, as_completed

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import emit_json_result, force_flush_all, get_spark_session, load_config, sql_literal

from pyspark_otel import instrument_streaming


def _await_streaming_progress(query, *, timeout_seconds: float = 45.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        try:
            if query.recentProgress:
                return
        except Exception:
            pass
        if not getattr(query, "isActive", True):
            break
        time.sleep(1)
    raise AssertionError(f"Streaming query {getattr(query, 'name', '<unknown>')} produced no progress")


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
query_name = f"simplest_streaming_{config.release_id}"

handle = instrument_streaming(spark, destination=destination)
query = None
try:
    query = (
        spark.readStream.format("rate").option("rowsPerSecond", 1).load()
        .writeStream.format("memory").queryName(query_name).outputMode("append")
        .trigger(availableNow=True)
        .start()
    )
    if not query.awaitTermination(45):
        raise AssertionError(f"Streaming query {query_name} did not terminate")
    _await_streaming_progress(query)
    query = None
    force_flush_all()

    checks = {
        "streaming_trace": (
            config.full_table_name("traces"),
            f"name = {sql_literal('streaming.batch.' + query_name)}",
        ),
        "streaming_log": (
            config.full_table_name("logs"),
            "event_name = 'streaming.query.progress' "
            f"AND CAST(body AS STRING) LIKE {sql_literal('%' + query_name + '%')}",
        ),
        "streaming_metric": (
            config.full_table_name("metrics"),
            "name = 'spark.streaming.batch_duration' "
            "AND variant_get(histogram.attributes, '$[\"spark.streaming.query.name\"]', 'STRING') = "
            f"{sql_literal(query_name)}",
        ),
    }
    persisted = _wait_for_checks_parallel(spark, config, checks)
finally:
    if query is not None:
        query.stop()
    handle.close()

emit_json_result(
    {
        "task": "simplest_streaming",
        "release_id": config.release_id,
        "destination": destination,
        "resolved_traces_table": handle.config.tables.traces,
        "query_name": query_name,
        "persisted": persisted,
    },
    dbutils=globals().get("dbutils"),
)
