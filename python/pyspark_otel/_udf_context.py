"""Executor TaskContext and worker export setting helpers for UDF tracing."""

from __future__ import annotations

import os
from typing import Any


def _task_context() -> Any:
    try:
        from pyspark import TaskContext
        return TaskContext.get()
    except Exception:
        return None


def _get_local_property(tc: Any, key: str) -> str | None:
    if tc is None:
        return None
    try:
        value = tc.getLocalProperty(key)
        return str(value) if value is not None else None
    except Exception:
        return None


def _parse_tag_value(tags: str, key: str) -> str | None:
    prefix = f"{key}:"
    wrapped_prefix = f"_Tag_{prefix}"
    for raw in tags.split(","):
        tag = raw.strip()
        if tag.startswith(prefix):
            value = tag[len(prefix):].strip()
            if value:
                return value
        idx = tag.find(wrapped_prefix) if tag.startswith("SparkConnect_") else -1
        if idx >= 0:
            value = tag[idx + len(wrapped_prefix):].strip()
            if value:
                return value
    return None


def _traceparent_from_task_context(tc: Any) -> str | None:
    return _context_header_from_task_context(tc, "traceparent")


def _context_header_from_task_context(tc: Any, key: str) -> str | None:
    direct = _get_local_property(tc, key)
    if direct:
        return direct
    tags = _get_local_property(tc, "spark.job.tags")
    return _parse_tag_value(tags, key) if tags else None


def _tracestate_from_task_context(tc: Any) -> str | None:
    return _context_header_from_task_context(tc, "tracestate")


def _baggage_from_task_context(tc: Any) -> str | None:
    return _context_header_from_task_context(tc, "baggage")


def _trace_carrier(tc: Any) -> dict[str, str]:
    return {
        key: value
        for key in ("traceparent", "tracestate", "baggage")
        if (value := _context_header_from_task_context(tc, key))
    }


def _safe_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except Exception:
        return None


def _parse_bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in ("1", "true", "yes", "y", "on"):
        return True
    if normalized in ("0", "false", "no", "n", "off"):
        return False
    return default


def _parse_float(value: str | None, default: float) -> float:
    if value is None:
        return default
    try:
        parsed = float(value)
        if parsed < 0.0:
            return 0.0
        if parsed > 1.0:
            return 1.0
        return parsed
    except Exception:
        return default


def _parse_int(value: str | None, default: int) -> int:
    if value is None:
        return default
    try:
        parsed = int(value)
        return max(0, parsed)
    except Exception:
        return default


def _first_non_empty(*values: str | None) -> str | None:
    for value in values:
        if value is not None and value != "":
            return value
    return None


def _destination_traces_table(destination: str | None) -> str:
    clean = str(destination or "").strip()
    parts = clean.split(".", 1)
    if len(parts) != 2 or not parts[0] or not parts[1]:
        return ""
    return f"{parts[0]}.{parts[1]}.otel_spans"


def _conf_or_env(tc: Any, conf_key: str, *env_keys: str) -> str | None:
    local = _get_local_property(tc, conf_key)
    if local:
        return local
    for env_key in env_keys:
        value = os.getenv(env_key)
        if value:
            return value
    return None


def _worker_trace_export_settings(tc: Any) -> tuple[str, str, str, str, str, str, str, str, str, str]:
    endpoint = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.exporter.otlp.endpoint",
            "PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT",
            "OTEL_EXPORTER_OTLP_ENDPOINT",
        )
    )
    if not endpoint:
        try:
            from pyspark_otel._export_auth import detect_runtime_workspace_host
            from pyspark_otel.config import workspace_to_otlp_endpoint

            endpoint = workspace_to_otlp_endpoint(detect_runtime_workspace_host())
        except Exception:
            endpoint = ""

    destination = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.databricks.destination",
            "PYSPARK_OTEL_DATABRICKS_DESTINATION",
        )
    )
    traces_table = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.databricks.traces.table",
            "PYSPARK_OTEL_DATABRICKS_TRACES_TABLE",
        ),
        _destination_traces_table(destination),
    )
    service_name = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.service.name",
            "PYSPARK_OTEL_SERVICE_NAME",
            "OTEL_SERVICE_NAME",
        ),
        "spark-udf",
    )
    protocol = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.exporter.otlp.protocol",
            "PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL",
            "OTEL_EXPORTER_OTLP_PROTOCOL",
        ),
        "http/protobuf",
    )
    auth_token = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.auth.token",
            "PYSPARK_OTEL_AUTH_TOKEN",
        )
    )
    auth_client_id = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.auth.client.id",
            "PYSPARK_OTEL_AUTH_CLIENT_ID",
        )
    )
    auth_client_secret = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.auth.client.secret",
            "PYSPARK_OTEL_AUTH_CLIENT_SECRET",
        )
    )
    auth_token_url = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.auth.token.url",
            "PYSPARK_OTEL_AUTH_TOKEN_URL",
        )
    )
    auth_scopes = _first_non_empty(
        _conf_or_env(
            tc,
            "spark.otel.auth.scopes",
            "PYSPARK_OTEL_AUTH_SCOPES",
        )
    )
    return (
        endpoint or "",
        traces_table or "",
        service_name or "spark-udf",
        protocol or "http/protobuf",
        os.getenv("PYSPARK_OTEL_AUTH_MODE", ""),
        auth_token or "",
        auth_client_id or "",
        auth_client_secret or "",
        auth_token_url or "",
        auth_scopes or "",
    )
