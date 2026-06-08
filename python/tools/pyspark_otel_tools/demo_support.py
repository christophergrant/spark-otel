from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone

from pyspark_otel.config import OtelConfig
from pyspark_otel.tables import ensure_otel_tables


def split_uc_table_name(table_name: str) -> tuple[str, str, str]:
    parts = [part.strip() for part in table_name.split(".") if part.strip()]
    if len(parts) != 3:
        raise ValueError(f"Expected catalog.schema.table, got: {table_name}")
    return parts[0], parts[1], parts[2]


def sql_string(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "''")


def new_run_id() -> str:
    return f"{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"


def build_uc_config(
    *,
    traces_table: str = "",
    logs_table: str = "",
    metrics_table: str = "",
    service_name: str,
) -> OtelConfig:
    fq_tables = [table for table in (traces_table, logs_table, metrics_table) if table]
    if not fq_tables:
        raise ValueError("At least one fully-qualified telemetry table is required")

    catalog = ""
    schema = ""
    table_names: dict[str, str] = {"traces": "", "logs": "", "metrics": ""}

    for signal_name, fq_table in (
        ("traces", traces_table),
        ("logs", logs_table),
        ("metrics", metrics_table),
    ):
        if not fq_table:
            continue
        current_catalog, current_schema, table_name = split_uc_table_name(fq_table)
        if not catalog:
            catalog = current_catalog
            schema = current_schema
        elif (current_catalog, current_schema) != (catalog, schema):
            raise ValueError("All telemetry tables must share the same catalog.schema")
        table_names[signal_name] = table_name

    return OtelConfig.for_unity_catalog(
        catalog,
        schema,
        traces_table=table_names["traces"],
        logs_table=table_names["logs"],
        metrics_table=table_names["metrics"],
        service_name=service_name,
    )


def fresh_filter(service_name: str, window_start: datetime, *extra_clauses: str) -> str:
    clauses = [
        f"date >= DATE '{window_start.date().isoformat()}'",
        f"time >= TIMESTAMP '{window_start.strftime('%Y-%m-%d %H:%M:%S')}'",
        f"service_name = '{sql_string(service_name)}'",
    ]
    clauses.extend(extra_clauses)
    return "\n  AND ".join(clauses)


def poll_count(spark_session, sql_text: str, *, label: str, timeout_seconds: int) -> int:
    deadline = time.time() + timeout_seconds
    last_count = -1
    while time.time() < deadline:
        count = int(spark_session.sql(sql_text).collect()[0]["row_count"])
        if count != last_count:
            print(f"[demo_suite] {label}={count}")
            last_count = count
        if count > 0:
            return count
        time.sleep(5)
    raise AssertionError(f"Timed out waiting for {label}")


def poll_rows(spark_session, sql_text: str, *, label: str, timeout_seconds: int, min_rows: int = 1) -> list[dict]:
    deadline = time.time() + timeout_seconds
    last_count = -1
    while time.time() < deadline:
        rows = [row.asDict(recursive=True) for row in spark_session.sql(sql_text).collect()]
        count = len(rows)
        if count != last_count:
            print(f"[demo_suite] {label}={count}")
            last_count = count
        if count >= min_rows:
            return rows
        time.sleep(5)
    raise AssertionError(f"Timed out waiting for {label}")


def poll_trace_bridge_rows(
    spark_session,
    *,
    traces_table: str,
    trace_id: str,
    root_span_id: str,
    timeout_seconds: int,
) -> list[dict]:
    sql_text = f"""
    SELECT
      service_name,
      name,
      span_id,
      parent_span_id,
      trace_id
    FROM {traces_table}
    WHERE date >= current_date() - INTERVAL 1 DAY
      AND trace_id = '{sql_string(trace_id)}'
      AND (
        name = 'demo.trace_bridge.root'
        OR name = 'spark.sql'
        OR name LIKE 'sql.query%'
      )
    ORDER BY time ASC
    """
    deadline = time.time() + timeout_seconds
    last_counts: tuple[int, int, int] | None = None
    while time.time() < deadline:
        rows = [row.asDict(recursive=True) for row in spark_session.sql(sql_text).collect()]
        root_span_matches = [
            row for row in rows if row["name"] == "demo.trace_bridge.root" and row["span_id"] == root_span_id
        ]
        python_sql_matches = [
            row for row in rows if row["name"] == "spark.sql" and row["parent_span_id"] == root_span_id
        ]
        jvm_sql_matches = [row for row in rows if str(row["name"]).startswith("sql.query")]
        counts = (len(root_span_matches), len(python_sql_matches), len(jvm_sql_matches))
        if counts != last_counts:
            print(
                "[demo_suite] trace_bridge_check "
                f"root={counts[0]} python_sql={counts[1]} jvm_sql={counts[2]}"
            )
            last_counts = counts
        if root_span_matches and python_sql_matches and jvm_sql_matches:
            return rows
        time.sleep(5)
    raise AssertionError("Timed out waiting for trace bridge spans")


def variant_get(column: str, key: str, sql_type: str = "STRING") -> str:
    escaped = key.replace("\\", "\\\\").replace('"', '\\"').replace("'", "''")
    return f"variant_get({column}, '$[\"{escaped}\"]', '{sql_type}')"


def set_task_value(dbutils, key: str, value: str) -> None:
    try:
        dbutils.jobs.taskValues.set(key=key, value=value)
    except Exception:
        pass


def print_and_exit(dbutils, summary: dict) -> None:
    print(json.dumps(summary, indent=2, sort_keys=True))
    dbutils.notebook.exit(json.dumps(summary, sort_keys=True))


def ensure_otel_tables_for_fq_tables(
    spark_session,
    *,
    traces_table: str,
    logs_table: str,
    metrics_table: str,
) -> dict[str, object]:
    trace_catalog, trace_schema, trace_name = split_uc_table_name(traces_table)
    log_catalog, log_schema, log_name = split_uc_table_name(logs_table)
    metric_catalog, metric_schema, metric_name = split_uc_table_name(metrics_table)

    if (trace_catalog, trace_schema) != (log_catalog, log_schema) or (trace_catalog, trace_schema) != (
        metric_catalog,
        metric_schema,
    ):
        raise AssertionError("Demo suite expects traces, logs, and metrics tables to live in the same catalog.schema")

    return {
        "catalog": trace_catalog,
        "schema": trace_schema,
        "tables": ensure_otel_tables(
            spark_session,
            trace_catalog,
            trace_schema,
            traces_table=trace_name,
            logs_table=log_name,
            metrics_table=metric_name,
        ),
    }
