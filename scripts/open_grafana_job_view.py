#!/usr/bin/env python3
"""Resolve a Databricks job into a Grafana dashboard view."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import webbrowser
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
PYTHON_DIR = REPO_ROOT / "python"
if str(PYTHON_DIR) not in sys.path:
    sys.path.insert(0, str(PYTHON_DIR))

from pyspark_otel.config import DatabricksTables
from pyspark_otel.grafana_job_view import (
    DatabricksCliStatementExecutor,
    GrafanaClient,
    build_dashboard_url,
    build_trace_explore_url,
    candidate_identity,
    candidate_time_window,
    select_best_candidate,
    select_best_trace,
    trace_time_window,
)
from pyspark_otel.telemetry_query import OtelTelemetryQueryService, TelemetryQueryConfig, _resolve_table_arg


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job_id", help="Databricks job id")
    parser.add_argument("--run-id", default="", help="Optional Databricks run id")
    parser.add_argument(
        "--profile",
        default=os.getenv("PYSPARK_OTEL_MCP_PROFILE") or os.getenv("DATABRICKS_CONFIG_PROFILE", ""),
        help="Databricks CLI profile",
    )
    parser.add_argument(
        "--warehouse-id",
        default=os.getenv("PYSPARK_OTEL_MCP_WAREHOUSE_ID") or os.getenv("DATABRICKS_WAREHOUSE_ID", ""),
        help="SQL warehouse id for OTLP table queries",
    )
    parser.add_argument("--catalog", default=os.getenv("PYSPARK_OTEL_CATALOG", ""), help="Catalog for default OTLP tables")
    parser.add_argument("--schema", default=os.getenv("PYSPARK_OTEL_SCHEMA", ""), help="Schema for default OTLP tables")
    parser.add_argument(
        "--traces-table",
        default=os.getenv("PYSPARK_OTEL_TRACES_TABLE", ""),
        help="Explicit traces table",
    )
    parser.add_argument("--logs-table", default=os.getenv("PYSPARK_OTEL_LOGS_TABLE", ""), help="Explicit logs table")
    parser.add_argument(
        "--metrics-table",
        default=os.getenv("PYSPARK_OTEL_METRICS_TABLE", ""),
        help="Explicit metrics table",
    )
    parser.add_argument("--days", type=int, default=7, help="Lookback window for candidate discovery")
    parser.add_argument("--limit", type=int, default=10, help="Maximum Databricks run candidates to consider")
    parser.add_argument(
        "--grafana-url",
        default=os.getenv("PYSPARK_OTEL_GRAFANA_URL", ""),
        help="Grafana base URL",
    )
    parser.add_argument(
        "--grafana-user",
        default=os.getenv("PYSPARK_OTEL_GRAFANA_USER") or os.getenv("GRAFANA_USER", ""),
        help="Grafana username",
    )
    parser.add_argument(
        "--grafana-password",
        default=os.getenv("PYSPARK_OTEL_GRAFANA_PASSWORD") or os.getenv("GRAFANA_PASSWORD", ""),
        help="Grafana password",
    )
    parser.add_argument("--dashboard-uid", default="pyspark-otel-job-view", help="Grafana dashboard uid")
    parser.add_argument("--dashboard-title", default="PySpark OTel Job View", help="Grafana dashboard title")
    parser.add_argument(
        "--view",
        choices=("trace", "dashboard"),
        default="trace",
        help="Primary destination to open and print",
    )
    parser.add_argument("--open", action="store_true", help="Open the resolved Grafana URL in a browser")
    args = parser.parse_args()

    if not args.warehouse_id.strip():
        parser.error("--warehouse-id is required (or set PYSPARK_OTEL_MCP_WAREHOUSE_ID)")
    if not args.grafana_url.strip():
        parser.error("--grafana-url is required (or set PYSPARK_OTEL_GRAFANA_URL)")
    if not args.grafana_user.strip() or not args.grafana_password.strip():
        parser.error(
            "--grafana-user and --grafana-password are required "
            "(or set PYSPARK_OTEL_GRAFANA_USER / PYSPARK_OTEL_GRAFANA_PASSWORD)"
        )

    config = TelemetryQueryConfig(
        warehouse_id=args.warehouse_id.strip(),
        profile=args.profile.strip(),
        tables=DatabricksTables(
            traces=_resolve_table_arg(
                args.traces_table.strip(),
                catalog=args.catalog.strip(),
                schema=args.schema.strip(),
                default_name="otel_spans",
            ),
            logs=_resolve_table_arg(
                args.logs_table.strip(),
                catalog=args.catalog.strip(),
                schema=args.schema.strip(),
                default_name="otel_logs",
            ),
            metrics=_resolve_table_arg(
                args.metrics_table.strip(),
                catalog=args.catalog.strip(),
                schema=args.schema.strip(),
                default_name="otel_metrics",
            ),
        ),
    )
    config.validate()

    service = OtelTelemetryQueryService(config, DatabricksCliStatementExecutor(config))
    candidates_result = service.find_databricks_run_candidates(
        job_id=args.job_id.strip(),
        run_id=args.run_id.strip(),
        days=args.days,
        limit=args.limit,
    )

    grafana = GrafanaClient(
        base_url=args.grafana_url.strip(),
        username=args.grafana_user.strip(),
        password=args.grafana_password.strip(),
    )
    datasource_uids = grafana.datasource_uids()
    grafana.ensure_dashboard(
        dashboard_uid=args.dashboard_uid.strip(),
        title=args.dashboard_title.strip(),
        datasource_uids=datasource_uids,
    )

    candidates = list(candidates_result.get("candidates") or [])
    if not candidates:
        end_seconds = int(time.time())
        start_seconds = end_seconds - max(args.days * 86400, 3600)
        candidates = grafana.prometheus_job_candidates(
            args.job_id.strip(),
            start_seconds=start_seconds,
            end_seconds=end_seconds,
        )
    if not candidates:
        print(f"No Databricks or Grafana candidates found for job_id={args.job_id!r} run_id={args.run_id!r}.", file=sys.stderr)
        return 1

    summaries = {}
    for candidate in candidates:
        service_name = str(candidate.get("service_name") or "").strip()
        if not service_name:
            continue
        start_seconds, end_seconds = candidate_time_window(candidate)
        summaries[candidate_identity(candidate)] = grafana.signal_summary(
            service_name,
            start_seconds=start_seconds,
            end_seconds=end_seconds,
            datasource_uids=datasource_uids,
        )

    selection = select_best_candidate(candidates, summaries)
    if selection is None:
        print("No Grafana-backed candidate matched the Databricks job. Candidates were:", file=sys.stderr)
        print(json.dumps(candidates, indent=2), file=sys.stderr)
        return 2

    start_seconds, end_seconds = candidate_time_window(selection.candidate)
    dashboard_url = build_dashboard_url(
        grafana.base_url,
        dashboard_uid=args.dashboard_uid.strip(),
        service_name=str(selection.candidate.get("service_name") or ""),
        job_id=args.job_id.strip(),
        run_id=str(selection.candidate.get("databricks_run_id") or args.run_id.strip()),
        start_seconds=start_seconds,
        end_seconds=end_seconds,
    )
    traces = grafana.tempo_traces(
        str(selection.candidate.get("service_name") or ""),
        start_seconds=start_seconds,
        end_seconds=end_seconds,
        datasource_uids=datasource_uids,
    )
    chosen_trace = select_best_trace(traces)
    trace_url = ""
    if chosen_trace is not None:
        trace_start_seconds, trace_end_seconds = trace_time_window(chosen_trace)
        trace_url = build_trace_explore_url(
            grafana.base_url,
            trace_id=chosen_trace.trace_id,
            start_seconds=trace_start_seconds,
            end_seconds=trace_end_seconds,
        )
    primary_url = trace_url if args.view == "trace" and trace_url else dashboard_url

    payload = {
        "selected_candidate": selection.candidate,
        "grafana_signals": {
            "log_count": selection.signals.log_count,
            "trace_count": selection.signals.trace_count,
            "metric_series_count": selection.signals.metric_series_count,
            "sample_log_message": selection.signals.sample_log_message,
            "sample_trace_name": selection.signals.sample_trace_name,
            "sample_metric_name": selection.signals.sample_metric_name,
        },
        "selected_trace": (
            {
                "trace_id": chosen_trace.trace_id,
                "root_trace_name": chosen_trace.root_trace_name,
                "duration_ms": chosen_trace.duration_ms,
            }
            if chosen_trace is not None
            else None
        ),
        "primary_url": primary_url,
        "trace_url": trace_url,
        "dashboard_url": dashboard_url,
        "all_candidates": candidates,
    }
    print(json.dumps(payload, indent=2))
    if args.open:
        webbrowser.open(primary_url)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
