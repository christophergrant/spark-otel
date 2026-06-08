"""Query helpers for OTEL telemetry stored in Databricks UC tables.

This module keeps Databricks and MCP imports optional so the base package
continues to work in OSS Spark and serverless environments without extra deps.
"""

# ruff: noqa: E501

from __future__ import annotations

import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from pyspark_otel.config import DatabricksTables, coalesce_str

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_NUMERIC_ID_RE = re.compile(r"^\d+$")
_DISABLED_TABLE_NAMES = {"-", "false", "none", "off", "skip"}
_TABLE_ENV_SPECS = {
    "traces": ("PYSPARK_OTEL_TRACES_TABLE", "otel_spans"),
    "logs": ("PYSPARK_OTEL_LOGS_TABLE", "otel_logs"),
    "metrics": ("PYSPARK_OTEL_METRICS_TABLE", "otel_metrics"),
}
_RCA_LOG_RULES = (
    ("missing_table_or_relation", "high", "Recent error logs indicate a missing table, view, or unresolved relation.", ("table_or_view_not_found", "analysisexception", "does not exist", "cannot resolve", "not found", "no such table")),
    ("shuffle_or_executor_failure", "high", "Recent error logs indicate shuffle fetch instability or executor loss.", ("fetchfailed", "shuffle fetch failed", "metadata fetch failed", "failed to connect to", "executorlostfailure")),
    ("out_of_memory_or_memory_pressure", "high", "Recent error logs indicate memory exhaustion or GC pressure.", ("outofmemory", "oom", "java heap space", "gc overhead limit exceeded", "killed by external signal", "oom killer")),
    ("python_or_udf_failure", "medium", "Recent error logs point to Python worker or UDF execution failures.", ("pythonexception", "applyinarrow", "pandas udf", "udf", "py4jjavaerror")),
    ("authentication_or_authorization_failure", "high", "Recent error logs indicate authn/authz failure.", ("unauthorized", "forbidden", "permission denied", "access denied", "http 401", "http 403", "invalid access token")),
)
_RCA_NEXT_STEPS = {
    "missing_table_or_relation": ["Verify the referenced catalog, schema, and table/view names against the deployment environment.", "Check whether the failing code path assumes objects that were not created yet or are not visible to the current principal."],
    "shuffle_or_executor_failure": ["Inspect executor loss and shuffle service logs around the failing stage window.", "Check for skewed partitions, transient network issues, or executor decommissioning events on the cluster."],
    "out_of_memory_or_memory_pressure": ["Inspect task spill, skew, and GC-heavy stages to determine whether the failure is caused by wide shuffles or oversized partitions.", "Review executor memory sizing, partition counts, and any recent changes to caching, broadcast joins, or UDF payload sizes."],
    "python_or_udf_failure": ["Inspect the Python exception message and the UDF code path that produced it.", "Correlate the failing UDF span or log with the parent Spark stage to see whether the issue is deterministic or partition-specific."],
    "authentication_or_authorization_failure": ["Verify token freshness, workspace endpoint resolution, and the principal’s permissions on the target resources.", "Check whether the failure is in data-plane access, OTLP export auth, or Unity Catalog object permissions."],
    "spill_or_memory_pressure": ["Drill into the highest-spill stages/tasks to confirm whether spill is a symptom or the primary bottleneck.", "Review partition sizing, shuffle width, and memory settings before treating spill alone as the root cause."],
    "generic_spark_failure": ["Pull the full trace tree and the nearest WARN/ERROR logs for the failing window to isolate the first causal failure.", "If this is a serverless/connect run, correlate with query history because spark-otel lacks stage/task granularity there."],
}
_RCA_DEFAULT_NEXT_STEPS = ["Broaden the time window or relax the run filters to gather more context before drafting a final RCA."]


class TelemetryQueryError(RuntimeError):
    """Raised when a telemetry SQL query cannot be completed."""


class SqlExecutor(Protocol):
    def execute(self, statement: str, *, row_limit: int | None = None) -> list[dict[str, Any]]:
        """Run a SQL statement and return rows as dictionaries."""


@dataclass(frozen=True)
class TelemetryQueryConfig:
    warehouse_id: str
    tables: DatabricksTables
    host: str = ""
    profile: str = ""
    default_days: int = 7
    max_days: int = 30
    max_limit: int = 100
    statement_wait_timeout: str = "10s"
    max_poll_seconds: int = 45
    poll_interval_seconds: float = 1.0

    def validate(self) -> None:
        if not self.warehouse_id:
            raise ValueError("warehouse_id is required")
        if not self.tables.traces:
            raise ValueError("A traces table is required for telemetry queries")
        for table in (self.tables.traces, self.tables.logs, self.tables.metrics):
            if table:
                _quote_uc_table_name(table)
        if self.default_days <= 0:
            raise ValueError("default_days must be > 0")
        if self.max_days <= 0:
            raise ValueError("max_days must be > 0")
        if self.default_days > self.max_days:
            raise ValueError("default_days must be <= max_days")
        if self.max_limit <= 0:
            raise ValueError("max_limit must be > 0")
        if self.max_poll_seconds <= 0:
            raise ValueError("max_poll_seconds must be > 0")
        if self.poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be > 0")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> TelemetryQueryConfig:
        env = dict(os.environ if environ is None else environ)
        warehouse_id = coalesce_str(
            env.get("PYSPARK_OTEL_MCP_WAREHOUSE_ID"),
            env.get("DATABRICKS_WAREHOUSE_ID"),
        )
        catalog = coalesce_str(env.get("PYSPARK_OTEL_CATALOG"))
        schema = coalesce_str(env.get("PYSPARK_OTEL_SCHEMA"))

        tables = DatabricksTables(
            **{
                signal: _resolve_table_arg(env.get(env_key), catalog=catalog, schema=schema, default_name=default_name)
                for signal, (env_key, default_name) in _TABLE_ENV_SPECS.items()
            }
        )

        config = cls(
            warehouse_id=warehouse_id,
            tables=tables,
            host=coalesce_str(env.get("PYSPARK_OTEL_MCP_HOST"), env.get("DATABRICKS_HOST")),
            profile=coalesce_str(
                env.get("PYSPARK_OTEL_MCP_PROFILE"),
                env.get("DATABRICKS_CONFIG_PROFILE"),
                env.get("DATABRICKS_PROFILE"),
            ),
            default_days=_env_int(env, "PYSPARK_OTEL_MCP_DEFAULT_DAYS", 7),
            max_days=_env_int(env, "PYSPARK_OTEL_MCP_MAX_DAYS", 30),
            max_limit=_env_int(env, "PYSPARK_OTEL_MCP_MAX_LIMIT", 100),
            statement_wait_timeout=coalesce_str(env.get("PYSPARK_OTEL_MCP_WAIT_TIMEOUT"), default="10s"),
            max_poll_seconds=_env_int(env, "PYSPARK_OTEL_MCP_MAX_POLL_SECONDS", 45),
        )
        config.validate()
        return config


class DatabricksStatementExecutor:
    """Execute SQL through Databricks statement execution."""

    def __init__(self, config: TelemetryQueryConfig):
        config.validate()
        self._config = config
        self._client: Any = None
        self._statement_api: Any = None
        self._sql_service: Any = None

    def execute(self, statement: str, *, row_limit: int | None = None) -> list[dict[str, Any]]:
        api = self._statement_execution_api()
        sql_service = self._sql_service
        response = api.execute_statement(
            statement=statement,
            warehouse_id=self._config.warehouse_id,
            disposition=sql_service.Disposition.INLINE,
            format=sql_service.Format.JSON_ARRAY,
            on_wait_timeout=sql_service.ExecuteStatementRequestOnWaitTimeout.CONTINUE,
            wait_timeout=self._config.statement_wait_timeout,
            row_limit=row_limit,
        )
        response = self._await_terminal_state(response)
        return self._collect_rows(response)

    def _statement_execution_api(self):
        if self._statement_api is not None:
            return self._statement_api

        try:
            from databricks.sdk import WorkspaceClient
            from databricks.sdk.service import sql as sql_service
        except ImportError as exc:
            raise RuntimeError(
                "Databricks SQL access requires repo tool dependencies. From the repo's `python/` directory, run "
                "`uv run --group tools python -m pyspark_otel_tools.mcp_server`."
            ) from exc

        from pyspark_otel._version import __version__

        kwargs: dict[str, Any] = {
            "product": "pyspark-otel-mcp",
            "product_version": __version__,
        }
        if self._config.host:
            kwargs["host"] = self._config.host
        if self._config.profile:
            kwargs["profile"] = self._config.profile

        self._client = WorkspaceClient(**kwargs)
        self._statement_api = self._client.statement_execution
        self._sql_service = sql_service
        return self._statement_api

    def _await_terminal_state(self, response):
        terminal = {
            self._sql_service.StatementState.SUCCEEDED,
            self._sql_service.StatementState.FAILED,
            self._sql_service.StatementState.CANCELED,
            self._sql_service.StatementState.CLOSED,
        }
        deadline = time.monotonic() + self._config.max_poll_seconds
        while True:
            status = getattr(response, "status", None)
            state = getattr(status, "state", None)
            if state in terminal:
                break
            statement_id = getattr(response, "statement_id", None)
            if not statement_id:
                raise TelemetryQueryError("Statement execution returned no statement_id while still running")
            if time.monotonic() >= deadline:
                raise TelemetryQueryError(
                    f"Statement {statement_id} did not complete within {self._config.max_poll_seconds} seconds"
                )
            time.sleep(self._config.poll_interval_seconds)
            response = self._statement_api.get_statement(statement_id)

        if getattr(response.status, "state", None) != self._sql_service.StatementState.SUCCEEDED:
            raise TelemetryQueryError(_statement_error_message(response))
        return response

    def _collect_rows(self, response) -> list[dict[str, Any]]:
        manifest = getattr(response, "manifest", None)
        schema = getattr(manifest, "schema", None)
        columns = [col.name or f"column_{index}" for index, col in enumerate(getattr(schema, "columns", []) or [])]
        statement_id = getattr(response, "statement_id", None)
        rows = self._rows_from_data_array(columns, getattr(response.result, "data_array", None) or [])

        next_chunk_index = getattr(response.result, "next_chunk_index", None)
        while next_chunk_index is not None and statement_id:
            chunk = self._statement_api.get_statement_result_chunk_n(statement_id, next_chunk_index)
            rows.extend(self._rows_from_data_array(columns, getattr(chunk, "data_array", None) or []))
            next_chunk_index = getattr(chunk, "next_chunk_index", None)

        return rows

    @staticmethod
    def _rows_from_data_array(columns: list[str], data_array: list[list[Any]]) -> list[dict[str, Any]]:
        if not columns:
            columns = [f"column_{index}" for index in range(len(data_array[0]))] if data_array else []
        return [{column: value for column, value in zip(columns, row)} for row in data_array]


class OtelTelemetryQueryService:
    """Higher-level questions over OTEL span, log, and metric tables."""

    def __init__(self, config: TelemetryQueryConfig, executor: SqlExecutor):
        config.validate()
        self._config = config
        self._executor = executor
        self._traces_table = _quote_uc_table_name(config.tables.traces)
        self._logs_table = _quote_uc_table_name(config.tables.logs) if config.tables.logs else ""
        self._metrics_table = _quote_uc_table_name(config.tables.metrics) if config.tables.metrics else ""

    def describe_databricks_run(
        self,
        *,
        job_id: str = "",
        run_id: str = "",
        days: int | None = None,
        include_logs: bool = True,
        limit: int = 25,
    ) -> dict[str, Any]:
        job_id, run_id = _normalize_run_filters(job_id, run_id, require_any=True)

        days = self._bounded_days(days)
        limit = self._bounded_limit(limit)
        filters = self._resource_filters("s", job_id=job_id, run_id=run_id)
        summary = self._query_rows(self._describe_run_summary_sql(days, filters), row_limit=1)
        operations = self._query_rows(self._describe_run_operations_sql(days, filters, limit), row_limit=limit)
        spark_jobs = self._query_rows(self._describe_run_jobs_sql(days, filters, limit), row_limit=limit)

        notes: list[str] = []
        recent_logs: list[dict[str, Any]] = []
        if include_logs:
            recent_logs, log_notes = self.recent_error_logs(job_id=job_id, run_id=run_id, days=days, limit=limit)
            notes.extend(log_notes)
        else:
            notes.append("Logs were skipped because include_logs=false.")

        return {
            "filters": self._result_filters(job_id, run_id, days, limit),
            "summary": summary[0] if summary else {},
            "operations": operations,
            "spark_jobs": spark_jobs,
            "recent_logs": recent_logs,
            "notes": notes,
        }

    def find_databricks_run_candidates(
        self,
        *,
        job_id: str = "",
        run_id: str = "",
        days: int | None = None,
        limit: int = 10,
    ) -> dict[str, Any]:
        job_id, run_id = _normalize_run_filters(job_id, run_id, require_any=True)
        days = self._bounded_days(days)
        limit = self._bounded_limit(limit)

        return {
            "filters": self._result_filters(job_id, run_id, days, limit),
            "candidates": self._query_rows(
                self._find_run_candidates_sql(days, job_id=job_id, run_id=run_id, limit=limit),
                row_limit=limit,
            ),
        }

    def recent_error_logs(
        self,
        *,
        job_id: str = "",
        run_id: str = "",
        days: int | None = None,
        limit: int = 25,
    ) -> tuple[list[dict[str, Any]], list[str]]:
        job_id, run_id = _normalize_run_filters(job_id, run_id)
        days = self._bounded_days(days)
        limit = self._bounded_limit(limit)
        if not self._logs_table:
            return [], ["No logs table is configured for this telemetry server."]

        filters = self._resource_filters("l", job_id=job_id, run_id=run_id)
        try:
            logs = self._query_rows(self._recent_error_logs_sql(days, filters, limit), row_limit=limit)
            return logs, []
        except TelemetryQueryError as exc:
            if _is_missing_table_error(str(exc)):
                return [], [f"Logs table is unavailable: {self._config.tables.logs}"]
            raise

    def top_spill_jobs(
        self,
        *,
        days: int | None = None,
        limit: int = 10,
        job_id: str = "",
        run_id: str = "",
    ) -> dict[str, Any]:
        job_id, run_id = _normalize_run_filters(job_id, run_id)
        days = self._bounded_days(days)
        limit = self._bounded_limit(limit)
        notes: list[str] = []

        if self._logs_table:
            try:
                rows = self._query_rows(
                    self._top_spill_jobs_from_logs_sql(days, limit, job_id=job_id, run_id=run_id),
                    row_limit=limit,
                )
                return {
                    "filters": self._result_filters(job_id, run_id, days, limit),
                    "source": "task_logs",
                    "coverage": "disk_and_memory_spill",
                    "jobs": rows,
                    "notes": notes,
                }
            except TelemetryQueryError as exc:
                if _is_missing_table_error(str(exc)):
                    notes.append(f"Logs table is unavailable, falling back to metrics: {self._config.tables.logs}")
                else:
                    raise
        else:
            notes.append("No logs table is configured, using metrics fallback.")

        if not self._metrics_table:
            raise ValueError("A metrics table is required for spill ranking fallback")

        rows = self._query_rows(
            self._top_spill_jobs_from_metrics_sql(days, limit, job_id=job_id, run_id=run_id),
            row_limit=limit,
        )
        notes.append("Metrics fallback only covers disk spill; memory spill requires delivered task logs.")
        return {
            "filters": self._result_filters(job_id, run_id, days, limit),
            "source": "stage_metrics",
            "coverage": "disk_spill_only",
            "jobs": rows,
            "notes": notes,
        }

    def draft_databricks_run_rca(
        self,
        *,
        job_id: str = "",
        run_id: str = "",
        days: int | None = None,
        limit: int = 25,
    ) -> dict[str, Any]:
        job_id, run_id = _normalize_run_filters(job_id, run_id, require_any=True)

        days = self._bounded_days(days)
        limit = self._bounded_limit(limit)

        run_summary = self.describe_databricks_run(
            job_id=job_id,
            run_id=run_id,
            days=days,
            include_logs=True,
            limit=limit,
        )

        spill_summary: dict[str, Any] | None = None
        notes = list(run_summary.get("notes", []))
        try:
            spill_summary = self.top_spill_jobs(
                job_id=job_id,
                run_id=run_id,
                days=days,
                limit=min(limit, 10),
            )
            notes.extend(spill_summary.get("notes", []))
        except (TelemetryQueryError, ValueError) as exc:
            notes.append(f"Spill analysis unavailable: {exc}")

        findings, evidence, next_steps = _build_rca_sections(
            summary=run_summary.get("summary", {}),
            operations=run_summary.get("operations", []),
            spark_jobs=run_summary.get("spark_jobs", []),
            recent_logs=run_summary.get("recent_logs", []),
            spill_summary=spill_summary,
        )

        return {
            "filters": run_summary["filters"],
            "summary": run_summary.get("summary", {}),
            "likely_root_causes": findings,
            "evidence": evidence,
            "recommended_next_steps": next_steps,
            "operations": run_summary.get("operations", []),
            "spark_jobs": run_summary.get("spark_jobs", []),
            "recent_logs": run_summary.get("recent_logs", []),
            "spill_summary": spill_summary,
            "notes": _dedupe_preserve_order(notes),
        }

    def _query_rows(self, statement: str, *, row_limit: int | None = None) -> list[dict[str, Any]]:
        return self._executor.execute(statement, row_limit=row_limit)

    @staticmethod
    def _result_filters(job_id: str, run_id: str, days: int, limit: int) -> dict[str, Any]:
        return {
            "databricks_job_id": job_id or None,
            "databricks_run_id": run_id or None,
            "days": days,
            "limit": limit,
        }

    def _bounded_days(self, days: int | None) -> int:
        value = self._config.default_days if days is None else int(days)
        if value <= 0:
            raise ValueError("days must be > 0")
        return min(value, self._config.max_days)

    def _bounded_limit(self, limit: int) -> int:
        value = int(limit)
        if value <= 0:
            raise ValueError("limit must be > 0")
        return min(value, self._config.max_limit)

    def _resource_filters(self, alias: str, *, job_id: str = "", run_id: str = "") -> str:
        filters = ["1 = 1"]
        if job_id:
            filters.append(f"{_resource_attr(alias, 'databricks.job.id')} = {_sql_string(job_id)}")
        if run_id:
            filters.append(f"{_resource_attr(alias, 'databricks.job.run.id')} = {_sql_string(run_id)}")
        return " AND ".join(filters)

    def _describe_run_summary_sql(self, days: int, filters: str) -> str:
        return f"""
SELECT
  MIN(s.time) AS first_seen,
  MAX(s.time) AS last_seen,
  COUNT(*) AS span_count,
  COUNT(DISTINCT s.trace_id) AS trace_count,
  SUM(CASE WHEN s.status.code = 'STATUS_CODE_ERROR' THEN 1 ELSE 0 END) AS error_span_count,
  COUNT(DISTINCT CASE WHEN s.name LIKE 'spark.job %' THEN s.span_id END) AS spark_job_span_count,
  COUNT(DISTINCT CASE WHEN s.name LIKE 'spark.stage %' THEN s.span_id END) AS spark_stage_span_count,
  MAX(ROUND((s.end_time_unix_nano - s.start_time_unix_nano) / 1000000.0, 3)) AS max_span_duration_ms
FROM {self._traces_table} s
WHERE s.date >= current_date() - INTERVAL {days} DAY
  AND {filters}
""".strip()

    def _describe_run_operations_sql(self, days: int, filters: str, limit: int) -> str:
        return f"""
SELECT
  s.name,
  COUNT(*) AS span_count,
  SUM(CASE WHEN s.status.code = 'STATUS_CODE_ERROR' THEN 1 ELSE 0 END) AS error_span_count,
  ROUND(AVG((s.end_time_unix_nano - s.start_time_unix_nano) / 1000000.0), 3) AS avg_duration_ms,
  MAX(ROUND((s.end_time_unix_nano - s.start_time_unix_nano) / 1000000.0, 3)) AS max_duration_ms
FROM {self._traces_table} s
WHERE s.date >= current_date() - INTERVAL {days} DAY
  AND {filters}
GROUP BY s.name
ORDER BY error_span_count DESC, max_duration_ms DESC, span_count DESC
LIMIT {limit}
""".strip()

    def _describe_run_jobs_sql(self, days: int, filters: str, limit: int) -> str:
        return f"""
SELECT
  s.time,
  s.trace_id,
  {_variant_attr('s.attributes', 'spark.job.id', 'STRING')} AS spark_job_id,
  ROUND((s.end_time_unix_nano - s.start_time_unix_nano) / 1000000.0, 3) AS duration_ms,
  s.status.code AS status_code,
  s.status.message AS status_message
FROM {self._traces_table} s
WHERE s.date >= current_date() - INTERVAL {days} DAY
  AND {filters}
  AND s.name LIKE 'spark.job %'
ORDER BY s.time DESC
LIMIT {limit}
""".strip()

    def _recent_error_logs_sql(self, days: int, filters: str, limit: int) -> str:
        return f"""
SELECT
  l.time,
  l.severity_text,
  l.body::string AS message,
  l.trace_id,
  {_variant_attr('l.attributes', 'spark.stage.id', 'STRING')} AS spark_stage_id,
  {_variant_attr('l.attributes', 'spark.task.id', 'BIGINT')} AS spark_task_id,
  {_variant_attr('l.attributes', 'spark.task.failure_reason', 'STRING')} AS spark_task_failure_reason
FROM {self._logs_table} l
WHERE l.date >= current_date() - INTERVAL {days} DAY
  AND {filters}
  AND l.severity_text IN ('WARN', 'ERROR', 'FATAL')
ORDER BY l.time DESC
LIMIT {limit}
""".strip()

    def _find_run_candidates_sql(self, days: int, *, job_id: str, run_id: str, limit: int) -> str:
        selects = [
            self._candidate_signal_select(
                table=self._traces_table,
                alias="s",
                days=days,
                filters=self._resource_filters("s", job_id=job_id, run_id=run_id),
                count_expr="COUNT(*)",
                trace_count_expr="COUNT(DISTINCT s.trace_id)",
                signal_column="span_count",
            )
        ]
        if self._logs_table:
            selects.append(
                self._candidate_signal_select(
                    table=self._logs_table,
                    alias="l",
                    days=days,
                    filters=self._resource_filters("l", job_id=job_id, run_id=run_id),
                    count_expr="COUNT(*)",
                    trace_count_expr="CAST(0 AS BIGINT)",
                    signal_column="log_count",
                )
            )
        if self._metrics_table:
            selects.append(
                self._candidate_signal_select(
                    table=self._metrics_table,
                    alias="m",
                    days=days,
                    filters=self._resource_filters("m", job_id=job_id, run_id=run_id),
                    count_expr="COUNT(*)",
                    trace_count_expr="CAST(0 AS BIGINT)",
                    signal_column="metric_count",
                )
            )

        union_sql = "\nUNION ALL\n".join(selects)
        return f"""
WITH signal_rows AS (
{union_sql}
)
SELECT
  service_name,
  NULLIF(databricks_run_id, '') AS databricks_run_id,
  MIN(first_seen) AS first_seen,
  MAX(last_seen) AS last_seen,
  SUM(span_count) AS span_count,
  SUM(trace_count) AS trace_count,
  SUM(log_count) AS log_count,
  SUM(metric_count) AS metric_count,
  (
    CASE WHEN SUM(span_count) > 0 THEN 1 ELSE 0 END +
    CASE WHEN SUM(log_count) > 0 THEN 1 ELSE 0 END +
    CASE WHEN SUM(metric_count) > 0 THEN 1 ELSE 0 END
  ) AS signal_count
FROM signal_rows
GROUP BY service_name, databricks_run_id
ORDER BY signal_count DESC, last_seen DESC, span_count DESC, log_count DESC, metric_count DESC
LIMIT {limit}
""".strip()

    @staticmethod
    def _candidate_signal_select(
        *,
        table: str,
        alias: str,
        days: int,
        filters: str,
        count_expr: str,
        trace_count_expr: str,
        signal_column: str,
    ) -> str:
        counts = {
            "span_count": "CAST(0 AS BIGINT)",
            "trace_count": "CAST(0 AS BIGINT)",
            "log_count": "CAST(0 AS BIGINT)",
            "metric_count": "CAST(0 AS BIGINT)",
        }
        counts[signal_column] = count_expr
        counts["trace_count"] = trace_count_expr
        run_id_expr = f"COALESCE({_resource_attr(alias, 'databricks.job.run.id')}, '')"
        return f"""
  SELECT
    {alias}.service_name,
    {run_id_expr} AS databricks_run_id,
    MIN({alias}.time) AS first_seen,
    MAX({alias}.time) AS last_seen,
    {counts['span_count']} AS span_count,
    {counts['trace_count']} AS trace_count,
    {counts['log_count']} AS log_count,
    {counts['metric_count']} AS metric_count
  FROM {table} {alias}
  WHERE {alias}.date >= current_date() - INTERVAL {days} DAY
    AND {filters}
    AND COALESCE({alias}.service_name, '') <> ''
  GROUP BY {alias}.service_name, {run_id_expr}
""".strip()

    def _top_spill_jobs_from_logs_sql(self, days: int, limit: int, *, job_id: str, run_id: str) -> str:
        job_filters = self._resource_filters("j", job_id=job_id, run_id=run_id)
        return f"""
WITH job_spans AS (
  SELECT
    j.trace_id,
    j.span_id AS job_span_id,
    j.service_name,
    {_variant_attr('j.attributes', 'spark.job.id', 'STRING')} AS spark_job_id,
    {_resource_attr('j', 'databricks.job.id')} AS databricks_job_id,
    {_resource_attr('j', 'databricks.job.run.id')} AS databricks_run_id
  FROM {self._traces_table} j
  WHERE j.date >= current_date() - INTERVAL {days} DAY
    AND j.name LIKE 'spark.job %'
    AND {job_filters}
),
stage_spans AS (
  SELECT
    s.trace_id,
    s.parent_span_id AS job_span_id,
    {_variant_attr('s.attributes', 'spark.stage.id', 'STRING')} AS stage_id,
    {_variant_attr('s.attributes', 'spark.stage.attempt.id', 'STRING')} AS stage_attempt_id
  FROM {self._traces_table} s
  WHERE s.date >= current_date() - INTERVAL {days} DAY
    AND s.name LIKE 'spark.stage %'
),
task_logs AS (
  SELECT
    l.trace_id,
    {_variant_attr('l.attributes', 'spark.stage.id', 'STRING')} AS stage_id,
    {_variant_attr('l.attributes', 'spark.stage.attempt.id', 'STRING')} AS stage_attempt_id,
    CAST(COALESCE({_variant_attr('l.attributes', 'spark.task.disk_bytes_spilled', 'BIGINT')}, 0) AS BIGINT) AS disk_bytes_spilled,
    CAST(COALESCE({_variant_attr('l.attributes', 'spark.task.memory_bytes_spilled', 'BIGINT')}, 0) AS BIGINT) AS memory_bytes_spilled,
    l.time
  FROM {self._logs_table} l
  WHERE l.date >= current_date() - INTERVAL {days} DAY
    AND {_variant_attr('l.attributes', 'spark.task.id', 'BIGINT')} IS NOT NULL
    AND (
      COALESCE({_variant_attr('l.attributes', 'spark.task.disk_bytes_spilled', 'BIGINT')}, 0) > 0
      OR COALESCE({_variant_attr('l.attributes', 'spark.task.memory_bytes_spilled', 'BIGINT')}, 0) > 0
    )
)
SELECT
  j.databricks_job_id,
  j.databricks_run_id,
  j.spark_job_id,
  j.service_name,
  COUNT(*) AS spilled_task_count,
  SUM(t.disk_bytes_spilled) AS disk_bytes_spilled,
  SUM(t.memory_bytes_spilled) AS memory_bytes_spilled,
  SUM(t.disk_bytes_spilled + t.memory_bytes_spilled) AS total_bytes_spilled,
  MIN(t.time) AS first_seen,
  MAX(t.time) AS last_seen
FROM task_logs t
JOIN stage_spans s
  ON t.trace_id = s.trace_id
 AND t.stage_id = s.stage_id
 AND COALESCE(t.stage_attempt_id, '0') = COALESCE(s.stage_attempt_id, '0')
JOIN job_spans j
  ON s.trace_id = j.trace_id
 AND s.job_span_id = j.job_span_id
GROUP BY j.databricks_job_id, j.databricks_run_id, j.spark_job_id, j.service_name
ORDER BY total_bytes_spilled DESC, disk_bytes_spilled DESC, memory_bytes_spilled DESC
LIMIT {limit}
""".strip()

    def _top_spill_jobs_from_metrics_sql(self, days: int, limit: int, *, job_id: str, run_id: str) -> str:
        job_filters = self._resource_filters("j", job_id=job_id, run_id=run_id)
        metric_filters = self._resource_filters("m", job_id=job_id, run_id=run_id)
        return f"""
WITH spill_metrics AS (
  SELECT
    m.time,
    m.service_name,
    {_resource_attr('m', 'databricks.job.id')} AS databricks_job_id,
    {_resource_attr('m', 'databricks.job.run.id')} AS databricks_run_id,
    {_variant_attr('m.sum.attributes', 'spark.stage.id', 'STRING')} AS stage_id,
    {_variant_attr('m.sum.attributes', 'spark.stage.attempt.id', 'STRING')} AS stage_attempt_id,
    CAST(COALESCE(m.sum.value, 0) AS BIGINT) AS disk_bytes_spilled
  FROM {self._metrics_table} m
  WHERE m.date >= current_date() - INTERVAL {days} DAY
    AND m.name = 'spark.stage.shuffle.spill.disk'
    AND {metric_filters}
    AND COALESCE(m.sum.value, 0) > 0
),
job_spans AS (
  SELECT
    j.trace_id,
    j.span_id AS job_span_id,
    j.service_name,
    {_variant_attr('j.attributes', 'spark.job.id', 'STRING')} AS spark_job_id,
    {_resource_attr('j', 'databricks.job.id')} AS databricks_job_id,
    {_resource_attr('j', 'databricks.job.run.id')} AS databricks_run_id
  FROM {self._traces_table} j
  WHERE j.date >= current_date() - INTERVAL {days} DAY
    AND j.name LIKE 'spark.job %'
    AND {job_filters}
),
stage_spans AS (
  SELECT
    s.trace_id,
    s.parent_span_id AS job_span_id,
    {_resource_attr('s', 'databricks.job.id')} AS databricks_job_id,
    {_resource_attr('s', 'databricks.job.run.id')} AS databricks_run_id,
    {_variant_attr('s.attributes', 'spark.stage.id', 'STRING')} AS stage_id,
    {_variant_attr('s.attributes', 'spark.stage.attempt.id', 'STRING')} AS stage_attempt_id
  FROM {self._traces_table} s
  WHERE s.date >= current_date() - INTERVAL {days} DAY
    AND s.name LIKE 'spark.stage %'
)
SELECT
  COALESCE(j.databricks_job_id, m.databricks_job_id) AS databricks_job_id,
  COALESCE(j.databricks_run_id, m.databricks_run_id) AS databricks_run_id,
  j.spark_job_id,
  COALESCE(j.service_name, m.service_name) AS service_name,
  COUNT(*) AS spilled_stage_points,
  SUM(m.disk_bytes_spilled) AS disk_bytes_spilled,
  MIN(m.time) AS first_seen,
  MAX(m.time) AS last_seen
FROM spill_metrics m
LEFT JOIN stage_spans s
  ON COALESCE(m.databricks_job_id, '') = COALESCE(s.databricks_job_id, '')
 AND COALESCE(m.databricks_run_id, '') = COALESCE(s.databricks_run_id, '')
 AND m.stage_id = s.stage_id
 AND COALESCE(m.stage_attempt_id, '0') = COALESCE(s.stage_attempt_id, '0')
LEFT JOIN job_spans j
  ON s.trace_id = j.trace_id
 AND s.job_span_id = j.job_span_id
GROUP BY COALESCE(j.databricks_job_id, m.databricks_job_id),
         COALESCE(j.databricks_run_id, m.databricks_run_id),
         j.spark_job_id,
         COALESCE(j.service_name, m.service_name)
ORDER BY disk_bytes_spilled DESC
LIMIT {limit}
""".strip()


def _statement_error_message(response) -> str:
    status = getattr(response, "status", None)
    if status is None:
        return "Databricks SQL statement failed without a status payload"
    error = getattr(status, "error", None)
    if error is not None:
        error_dict = error.as_dict() if hasattr(error, "as_dict") else {}
        if message := error_dict.get("message") or error_dict.get("error_code"):
            return str(message)
    if (state := getattr(status, "state", None)) is not None:
        return f"Databricks SQL statement failed with state {state.value if hasattr(state, 'value') else state}"
    return "Databricks SQL statement failed"


def _env_int(environ: Mapping[str, str], key: str, default: int) -> int:
    raw = str(environ.get(key, "")).strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _normalize_run_filters(
    job_id: str = "",
    run_id: str = "",
    *,
    require_any: bool = False,
) -> tuple[str, str]:
    clean_job_id = str(job_id).strip()
    clean_run_id = str(run_id).strip()

    if require_any and not clean_job_id and not clean_run_id:
        raise ValueError("At least one of job_id or run_id is required")
    if clean_job_id and not _NUMERIC_ID_RE.match(clean_job_id):
        raise ValueError(f"job_id must be numeric, got: {clean_job_id!r}")
    if clean_run_id and not _NUMERIC_ID_RE.match(clean_run_id):
        raise ValueError(f"run_id must be numeric, got: {clean_run_id!r}")
    return clean_job_id, clean_run_id


def _resolve_table_arg(raw: str | None, *, catalog: str, schema: str, default_name: str) -> str:
    value = str(raw or "").strip()
    if value.lower() in _DISABLED_TABLE_NAMES:
        return ""
    if value:
        if value.count(".") == 2:
            return value
        if not catalog or not schema:
            raise ValueError(
                f"Table name '{value}' is not fully-qualified. Set PYSPARK_OTEL_CATALOG and PYSPARK_OTEL_SCHEMA "
                "or pass a catalog.schema.table value."
            )
        return f"{catalog}.{schema}.{value}"
    if catalog and schema:
        return f"{catalog}.{schema}.{default_name}"
    return ""


def _build_rca_sections(
    *,
    summary: Mapping[str, Any],
    operations: list[dict[str, Any]],
    spark_jobs: list[dict[str, Any]],
    recent_logs: list[dict[str, Any]],
    spill_summary: Mapping[str, Any] | None,
) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    evidence: list[str] = []
    findings: list[dict[str, Any]] = []
    next_steps: list[str] = []
    categories: dict[str, dict[str, Any]] = {}

    error_span_count = _to_int(summary.get("error_span_count"))
    span_count = _to_int(summary.get("span_count"))
    if error_span_count > 0:
        evidence.append(f"Observed {error_span_count} error span(s) out of {span_count} total span(s).")

    failing_jobs = [
        job for job in spark_jobs
        if str(job.get("status_code") or "").strip() == "STATUS_CODE_ERROR"
    ]
    if failing_jobs:
        job = failing_jobs[0]
        spark_job_id = job.get("spark_job_id") or "unknown"
        status_message = str(job.get("status_message") or "").strip()
        evidence.append(
            f"Spark job {spark_job_id} ended with STATUS_CODE_ERROR"
            + (f": {status_message}" if status_message else ".")
        )

    for log in recent_logs:
        message = str(log.get("message") or "").strip()
        normalized = message.lower()
        task_reason = str(log.get("spark_task_failure_reason") or "").strip()
        combined = f"{normalized} {task_reason.lower()}".strip()
        if not combined:
            continue

        for category, confidence, why, patterns in _RCA_LOG_RULES:
            if _matches_any(combined, *patterns):
                _record_category(
                    categories,
                    category,
                    confidence=confidence,
                    why=why,
                    evidence=f"Error log: {message[:240]}",
                )

    top_operation = operations[0] if operations else {}
    if _to_int(top_operation.get("error_span_count")) > 0:
        name = str(top_operation.get("name") or "unknown")
        evidence.append(
            f"Operation {name} has {_to_int(top_operation.get('error_span_count'))} error span(s)"
            f" with max duration {_to_float(top_operation.get('max_duration_ms')):.3f} ms."
        )

    if spill_summary:
        spill_jobs = spill_summary.get("jobs", [])
        if spill_jobs:
            top_spill = spill_jobs[0]
            total_spill = _to_int(
                top_spill.get("total_bytes_spilled") or top_spill.get("disk_bytes_spilled")
            )
            if total_spill > 0:
                evidence.append(
                    f"Spill analysis found {total_spill} spilled byte(s) for spark job "
                    f"{top_spill.get('spark_job_id') or 'unknown'}."
                )
                _record_category(
                    categories,
                    "spill_or_memory_pressure",
                    confidence="medium",
                    why="Task or stage telemetry shows material spill, which often correlates with memory pressure, wide shuffles, or poor partition sizing.",
                    evidence=f"Spill summary: {total_spill} spilled bytes for spark job {top_spill.get('spark_job_id') or 'unknown'}.",
                )

    if not categories:
        if error_span_count > 0 or recent_logs:
            categories["generic_spark_failure"] = {
                "category": "generic_spark_failure",
                "confidence": "low",
                "why": "The run has failures, but current telemetry does not isolate a specific root cause.",
                "supporting_evidence": evidence[:3] or ["Failures were observed in spans or logs."],
            }
        else:
            categories["insufficient_signal"] = {
                "category": "insufficient_signal",
                "confidence": "low",
                "why": "The telemetry slice does not show clear failures or high-signal error logs for the requested filters.",
                "supporting_evidence": ["No clear error spans or recent WARN/ERROR logs were found."],
            }

    findings = list(categories.values())
    for finding in findings:
        next_steps.extend(_next_steps_for_category(finding["category"]))

    return findings, _dedupe_preserve_order(evidence), _dedupe_preserve_order(next_steps)


def _record_category(
    categories: dict[str, dict[str, Any]],
    category: str,
    *,
    confidence: str,
    why: str,
    evidence: str,
) -> None:
    entry = categories.setdefault(
        category,
        {
            "category": category,
            "confidence": confidence,
            "why": why,
            "supporting_evidence": [],
        },
    )
    entry["supporting_evidence"] = _dedupe_preserve_order([*entry["supporting_evidence"], evidence])
    entry["confidence"] = _max_confidence(entry.get("confidence", "low"), confidence)


def _next_steps_for_category(category: str) -> list[str]:
    return _RCA_NEXT_STEPS.get(category, _RCA_DEFAULT_NEXT_STEPS)


def _matches_any(message: str, *patterns: str) -> bool:
    haystack = str(message or "").lower()
    return any(pattern in haystack for pattern in patterns)


def _max_confidence(left: str, right: str) -> str:
    order = {"low": 0, "medium": 1, "high": 2}
    return left if order.get(left, 0) >= order.get(right, 0) else right


def _dedupe_preserve_order(values: list[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for value in values:
        clean = str(value or "").strip()
        if not clean or clean in seen:
            continue
        seen.add(clean)
        result.append(clean)
    return result


def _to_int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _to_float(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _quote_uc_table_name(table: str) -> str:
    parts = [part.strip() for part in table.split(".")]
    if len(parts) != 3 or any(not part for part in parts):
        raise ValueError(f"Invalid UC table name '{table}'. Expected catalog.schema.table")
    invalid = [part for part in parts if not _IDENTIFIER_RE.fullmatch(part)]
    if invalid:
        raise ValueError(
            f"Unsupported UC identifier(s) in '{table}'. Only letters, numbers, '_' and '-' are supported."
        )
    return ".".join(f"`{part}`" for part in parts)


def _sql_string(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _variant_path(key: str) -> str:
    escaped = str(key).replace("\\", "\\\\").replace('"', '\\"').replace("'", "''")
    return f'$["{escaped}"]'


def _variant_attr(column: str, key: str, type_name: str) -> str:
    return f"variant_get({column}, '{_variant_path(key)}', '{type_name}')"


def _resource_attr(alias: str, key: str) -> str:
    prefix = f"{alias}." if alias else ""
    return _variant_attr(f"{prefix}resource.attributes", key, "STRING")


def _is_missing_table_error(message: str) -> bool:
    upper = message.upper()
    return any(token in upper for token in ("TABLE_OR_VIEW_NOT_FOUND", "NOT FOUND", "DOES NOT EXIST"))
