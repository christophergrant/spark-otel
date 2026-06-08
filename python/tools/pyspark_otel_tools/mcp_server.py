"""MCP server entrypoint for querying OTEL telemetry tables in Databricks."""

from __future__ import annotations

import argparse
import logging
import os
from collections.abc import Sequence
from typing import Any

from pyspark_otel.config import DatabricksTables
from pyspark_otel_tools.telemetry_query import (
    DatabricksStatementExecutor,
    OtelTelemetryQueryService,
    TelemetryQueryConfig,
    _env_int,
    _normalize_run_filters,
    _resolve_table_arg,
)

logger = logging.getLogger(__name__)


def _resolve_days(config: TelemetryQueryConfig, service: OtelTelemetryQueryService, days: int | None) -> int:
    bounded = getattr(service, "_bounded_days", None)
    if callable(bounded):
        return bounded(days)
    value = config.default_days if days is None else int(days)
    if value <= 0:
        raise ValueError("days must be > 0")
    return min(value, config.max_days)


def _resolve_limit(
    config: TelemetryQueryConfig,
    service: OtelTelemetryQueryService,
    limit: int | None,
    *,
    default: int,
) -> int:
    bounded = getattr(service, "_bounded_limit", None)
    if callable(bounded):
        return bounded(default if limit is None else int(limit))
    value = default if limit is None else int(limit)
    if value <= 0:
        raise ValueError("limit must be > 0")
    return min(value, config.max_limit)


def _tool_error_response(tool_name: str, exc: Exception) -> dict[str, str]:
    if isinstance(exc, ValueError):
        return {"error": str(exc)}
    logger.exception("%s failed", tool_name)
    return {"error": "Query failed. Check server logs for details."}


def build_server(
    config: TelemetryQueryConfig,
    *,
    executor: DatabricksStatementExecutor | None = None,
):
    """Build the MCP server with telemetry query tools."""
    try:
        from mcp.server.fastmcp import FastMCP
    except ImportError as exc:
        raise RuntimeError(
            "The MCP server requires repo tool dependencies. From the repo's `python/` directory, run "
            "`uv run --group tools python -m pyspark_otel_tools.mcp_server`."
        ) from exc

    service = OtelTelemetryQueryService(config, executor or DatabricksStatementExecutor(config))
    server = FastMCP("pyspark-otel-telemetry")

    @server.tool()
    def describe_databricks_run(
        job_id: str = "",
        run_id: str = "",
        days: int | None = None,
        include_logs: bool = True,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Summarize OTEL spans and any correlated WARN/ERROR logs for a Databricks job/run."""
        try:
            job_id, run_id = _normalize_run_filters(job_id, run_id)
            return service.describe_databricks_run(
                job_id=job_id,
                run_id=run_id,
                days=_resolve_days(config, service, days),
                include_logs=include_logs,
                limit=_resolve_limit(config, service, limit, default=25),
            )
        except Exception as exc:
            return _tool_error_response("describe_databricks_run", exc)

    @server.tool()
    def draft_databricks_run_rca(
        job_id: str = "",
        run_id: str = "",
        days: int | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Draft a structured RCA from OTEL spans, error logs, and spill signals for a Databricks job/run."""
        try:
            job_id, run_id = _normalize_run_filters(job_id, run_id)
            return service.draft_databricks_run_rca(
                job_id=job_id,
                run_id=run_id,
                days=_resolve_days(config, service, days),
                limit=_resolve_limit(config, service, limit, default=25),
            )
        except Exception as exc:
            return _tool_error_response("draft_databricks_run_rca", exc)

    @server.tool()
    def top_spill_jobs(
        days: int | None = None,
        limit: int | None = None,
        job_id: str = "",
        run_id: str = "",
    ) -> dict[str, Any]:
        """Rank Spark jobs by spilled bytes over the lookback window."""
        try:
            job_id, run_id = _normalize_run_filters(job_id, run_id)
            return service.top_spill_jobs(
                days=_resolve_days(config, service, days),
                limit=_resolve_limit(config, service, limit, default=10),
                job_id=job_id,
                run_id=run_id,
            )
        except Exception as exc:
            return _tool_error_response("top_spill_jobs", exc)

    @server.tool()
    def recent_error_logs(
        days: int | None = None,
        limit: int | None = None,
        job_id: str = "",
        run_id: str = "",
    ) -> dict[str, Any]:
        """Return recent WARN/ERROR/FATAL logs, optionally scoped to a Databricks job/run."""
        try:
            job_id, run_id = _normalize_run_filters(job_id, run_id)
            days = _resolve_days(config, service, days)
            limit = _resolve_limit(config, service, limit, default=25)
            logs, notes = service.recent_error_logs(days=days, limit=limit, job_id=job_id, run_id=run_id)
            return {
                "filters": {
                    "databricks_job_id": job_id or None,
                    "databricks_run_id": run_id or None,
                    "days": days,
                    "limit": limit,
                },
                "logs": logs,
                "notes": notes,
            }
        except Exception as exc:
            return _tool_error_response("recent_error_logs", exc)

    return server


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    config = _config_from_args(args)
    server = build_server(config)
    server.run(transport="stdio")
    return 0


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="MCP server for querying pyspark-otel telemetry in Databricks")
    parser.add_argument("--warehouse-id", default="")
    parser.add_argument("--host", default="")
    parser.add_argument("--profile", default="")
    parser.add_argument("--catalog", default="")
    parser.add_argument("--schema", default="")
    parser.add_argument("--traces-table", default="")
    parser.add_argument("--logs-table", default="")
    parser.add_argument("--metrics-table", default="")
    parser.add_argument("--default-days", type=int, default=None)
    parser.add_argument("--max-days", type=int, default=None)
    parser.add_argument("--max-limit", type=int, default=None)
    parser.add_argument("--wait-timeout", default="")
    parser.add_argument("--max-poll-seconds", type=int, default=None)
    return parser.parse_args(argv)


def _config_from_args(args: argparse.Namespace) -> TelemetryQueryConfig:
    env = os.environ
    warehouse_id = (
        args.warehouse_id.strip()
        or str(env.get("PYSPARK_OTEL_MCP_WAREHOUSE_ID", "")).strip()
        or str(env.get("DATABRICKS_WAREHOUSE_ID", "")).strip()
    )
    host = (
        args.host.strip()
        or str(env.get("PYSPARK_OTEL_MCP_HOST", "")).strip()
        or str(env.get("DATABRICKS_HOST", "")).strip()
    )
    profile = (
        args.profile.strip()
        or str(env.get("PYSPARK_OTEL_MCP_PROFILE", "")).strip()
        or str(env.get("DATABRICKS_CONFIG_PROFILE", "")).strip()
        or str(env.get("DATABRICKS_PROFILE", "")).strip()
    )
    catalog = args.catalog.strip() or str(env.get("PYSPARK_OTEL_CATALOG", "")).strip()
    schema = args.schema.strip() or str(env.get("PYSPARK_OTEL_SCHEMA", "")).strip()

    config = TelemetryQueryConfig(
        warehouse_id=warehouse_id,
        host=host,
        profile=profile,
        tables=DatabricksTables(
            traces=_resolve_table_arg(
                args.traces_table or env.get("PYSPARK_OTEL_TRACES_TABLE", ""),
                catalog=catalog,
                schema=schema,
                default_name="otel_spans",
            ),
            logs=_resolve_table_arg(
                args.logs_table or env.get("PYSPARK_OTEL_LOGS_TABLE", ""),
                catalog=catalog,
                schema=schema,
                default_name="otel_logs",
            ),
            metrics=_resolve_table_arg(
                args.metrics_table or env.get("PYSPARK_OTEL_METRICS_TABLE", ""),
                catalog=catalog,
                schema=schema,
                default_name="otel_metrics",
            ),
        ),
        default_days=(
            args.default_days
            if args.default_days is not None
            else _env_int(env, "PYSPARK_OTEL_MCP_DEFAULT_DAYS", 7)
        ),
        max_days=(
            args.max_days
            if args.max_days is not None
            else _env_int(env, "PYSPARK_OTEL_MCP_MAX_DAYS", 30)
        ),
        max_limit=(
            args.max_limit
            if args.max_limit is not None
            else _env_int(env, "PYSPARK_OTEL_MCP_MAX_LIMIT", 100)
        ),
        statement_wait_timeout=(
            args.wait_timeout.strip()
            or str(env.get("PYSPARK_OTEL_MCP_WAIT_TIMEOUT", "")).strip()
            or "10s"
        ),
        max_poll_seconds=(
            args.max_poll_seconds
            if args.max_poll_seconds is not None
            else _env_int(env, "PYSPARK_OTEL_MCP_MAX_POLL_SECONDS", 45)
        ),
    )
    config.validate()
    return config


if __name__ == "__main__":
    raise SystemExit(main())
