# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate simplest Classic JVM listener setup against Databricks UC OTLP tables."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor, as_completed

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import emit_json_result, get_spark_session, load_config, sql_literal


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
service_name = str(
    spark.conf.get("spark.otel.service.name", f"pyspark-otel-simplest-classic-{config.release_id}") or ""
)
job_group_id = f"simplest-classic-{config.release_id}"
marker = f"{job_group_id}-marker"

actual_destination = str(spark.conf.get("spark.otel.databricks.destination", "") or "").strip()
if actual_destination != destination:
    raise AssertionError(f"Expected spark.otel.databricks.destination={destination!r}, got {actual_destination!r}")

actual_listener = str(spark.conf.get("spark.extraListeners", "") or "")
if "com.databrickslabs.otel.spark.OtelSparkListener" not in actual_listener:
    raise AssertionError(f"Classic JVM listener is not configured: spark.extraListeners={actual_listener!r}")

spark.sparkContext.setJobGroup(job_group_id, marker)
try:
    spark.sql(f"SELECT {sql_literal(marker)} AS marker, id FROM range(200)").collect()
finally:
    spark.sparkContext.setJobGroup("", "")

service_filter = f"service_name = {sql_literal(service_name)}"
checks = {
    "classic_sql_trace": (
        config.full_table_name("traces"),
        f"{service_filter} "
        "AND name LIKE 'sql.query %' "
        f"AND variant_get(attributes, '$[\"spark.sql.job_group_id\"]', 'STRING') = {sql_literal(job_group_id)}",
    ),
    "classic_job_trace": (
        config.full_table_name("traces"),
        f"{service_filter} AND name LIKE 'spark.job %'",
    ),
    "classic_query_log": (
        config.full_table_name("logs"),
        f"{service_filter} "
        "AND variant_get(attributes, '$[\"event.name\"]', 'STRING') = 'sql.query.success'",
    ),
    "classic_job_metric": (
        config.full_table_name("metrics"),
        f"{service_filter} AND name = 'spark.job.count' AND `sum`.value >= 1",
    ),
    "classic_resource": (
        config.full_table_name("traces"),
        f"{service_filter} "
        "AND name LIKE 'sql.query %' "
        "AND variant_get(resource.attributes, '$[\"databricks.compute.type\"]', 'STRING') = 'job_cluster' "
        "AND variant_get(resource.attributes, '$[\"databricks.cluster.id\"]', 'STRING') IS NOT NULL",
    ),
}
persisted = _wait_for_checks_parallel(spark, config, checks)

emit_json_result(
    {
        "task": "simplest_classic_jvm",
        "release_id": config.release_id,
        "destination": destination,
        "service_name": service_name,
        "job_group_id": job_group_id,
        "marker": marker,
        "persisted": persisted,
    },
    dbutils=globals().get("dbutils"),
)
