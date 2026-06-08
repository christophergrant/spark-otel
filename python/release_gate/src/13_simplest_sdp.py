# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate simplest SDP setup against Databricks UC OTLP tables."""

from __future__ import annotations

import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import emit_json_result, get_spark_session, load_config, sql_literal

import pyspark_otel.sdp.lifecycle as sdp_lifecycle_mod
from pyspark_otel import instrument_sdp
from pyspark_otel.sdp.config import _get_spark_session


def _slug(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", value).strip("_") or "release"


def _iso_at(offset_seconds: int) -> str:
    ts = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _event(
    event_type: str,
    timestamp: str,
    *,
    update_id: str,
    pipeline_id: str,
    origin_extra=None,
    details=None,
):
    origin = {
        "update_id": update_id,
        "pipeline_id": pipeline_id,
        "pipeline_name": "pyspark-otel-simplest-sdp-e2e",
    }
    if origin_extra:
        origin.update(origin_extra)
    return {
        "event_type": event_type,
        "timestamp": timestamp,
        "origin": origin,
        "details": details or {},
    }


def _sdp_events(*, update_id: str, pipeline_id: str, flow_name: str) -> list[dict]:
    flow_id = f"flow-{_slug(update_id)}"
    return [
        _event(
            "create_update",
            _iso_at(0),
            update_id=update_id,
            pipeline_id=pipeline_id,
            details={"create_update": {"full_refresh": False, "cause": "SIMPLEST_E2E"}},
        ),
        _event(
            "update_progress",
            _iso_at(1),
            update_id=update_id,
            pipeline_id=pipeline_id,
            details={"update_progress": {"state": "RUNNING"}},
        ),
        _event(
            "flow_progress",
            _iso_at(2),
            update_id=update_id,
            pipeline_id=pipeline_id,
            origin_extra={"flow_name": flow_name, "flow_id": flow_id},
            details={
                "flow_progress": {
                    "status": "RUNNING",
                    "flow_name": flow_name,
                    "metrics": {"num_output_rows": 7, "backlog_bytes": 0},
                }
            },
        ),
        _event(
            "flow_progress",
            _iso_at(3),
            update_id=update_id,
            pipeline_id=pipeline_id,
            origin_extra={"flow_name": flow_name, "flow_id": flow_id},
            details={
                "flow_progress": {
                    "status": "COMPLETED",
                    "flow_name": flow_name,
                    "metrics": {"num_output_rows": 11, "backlog_bytes": 0, "backlog_files": 0},
                }
            },
        ),
        _event(
            "update_progress",
            _iso_at(4),
            update_id=update_id,
            pipeline_id=pipeline_id,
            details={"update_progress": {"state": "COMPLETED"}},
        ),
    ]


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
release_slug = _slug(config.release_id)
update_id = f"simplest-sdp-{release_slug}"
pipeline_id = f"simplest-sdp-pipeline-{release_slug}"
flow_name = f"{config.catalog}.{config.schema}.simplest_sdp_flow_{release_slug}"

try:
    from pyspark.sql import SparkSession

    SparkSession.setActiveSession(spark)
except Exception:
    pass
if _get_spark_session() is None:
    raise AssertionError("instrument_sdp(destination) requires an active SparkSession")

handle = None
try:
    handle = instrument_sdp(
        destination=destination,
        instrument_streaming=False,
        heartbeat_interval_s=0,
        max_events_per_update=1000,
    )

    handler = getattr(sdp_lifecycle_mod, "_active_handler", None)
    if handler is None:
        raise AssertionError("instrument_sdp(destination) did not install an active SDP handler")

    for event in _sdp_events(update_id=update_id, pipeline_id=pipeline_id, flow_name=flow_name):
        handler.handle_event(event)
    handler.flush()
finally:
    if handle is not None:
        handle.close()

checks = {
    "sdp_update_trace": (
        config.full_table_name("traces"),
        "name = 'sdp.pipeline.update' "
        f"AND variant_get(attributes, '$[\"sdp.update.id\"]', 'STRING') = {sql_literal(update_id)} "
        f"AND variant_get(attributes, '$[\"sdp.pipeline.id\"]', 'STRING') = {sql_literal(pipeline_id)}",
    ),
    "sdp_flow_trace": (
        config.full_table_name("traces"),
        f"name = {sql_literal('sdp.flow.' + flow_name)} "
        f"AND variant_get(attributes, '$[\"sdp.flow.name\"]', 'STRING') = {sql_literal(flow_name)}",
    ),
    "sdp_event_log": (
        config.full_table_name("logs"),
        f"CAST(body AS STRING) LIKE {sql_literal('%' + update_id + '%')} "
        f"AND variant_get(attributes, '$[\"sdp.update.id\"]', 'STRING') = {sql_literal(update_id)} "
        "AND variant_get(attributes, '$[\"sdp.event.type\"]', 'STRING') = 'flow_progress'",
    ),
    "sdp_output_rows_metric": (
        config.full_table_name("metrics"),
        "name = 'sdp.flow.output_rows' "
        "AND `sum`.value >= 1 "
        f"AND variant_get(`sum`.attributes, '$[\"sdp.flow.name\"]', 'STRING') = {sql_literal(flow_name)}",
    ),
    "sdp_update_duration_metric": (
        config.full_table_name("metrics"),
        "name = 'sdp.pipeline.update_duration_ms' "
        "AND histogram.count >= 1 "
        f"AND variant_get(histogram.attributes, '$[\"sdp.pipeline.id\"]', 'STRING') = {sql_literal(pipeline_id)}",
    ),
    "serverless_resource": (
        config.full_table_name("traces"),
        "name = 'sdp.pipeline.update' "
        f"AND variant_get(attributes, '$[\"sdp.update.id\"]', 'STRING') = {sql_literal(update_id)} "
        "AND variant_get(resource.attributes, '$[\"databricks.compute.type\"]', 'STRING') = 'serverless'",
    ),
}
persisted = _wait_for_checks_parallel(spark, config, checks)

emit_json_result(
    {
        "task": "simplest_sdp",
        "release_id": config.release_id,
        "destination": destination,
        "resolved_traces_table": handle.config.tables.traces,
        "update_id": update_id,
        "pipeline_id": pipeline_id,
        "flow_name": flow_name,
        "persisted": persisted,
    },
    dbutils=globals().get("dbutils"),
)
