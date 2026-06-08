"""Python logging filters that add trace correlation attributes."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

_RESOURCE_CORRELATION_KEYS = frozenset(
    {
        "databricks.workspace.id",
        "databricks.cluster.id",
        "databricks.job.id",
        "databricks.job.run.id",
        "databricks.job.run.task.id",
        "databricks.pipeline.id",
        "spark.app.name",
        "spark.application.id",
    }
)


class LogCorrelationFilter(logging.Filter):
    """Add trace/span and selected Databricks resource attributes to logs."""

    def __init__(self, *, resource_attrs: Mapping[str, Any] | None = None) -> None:
        super().__init__()
        self._resource_attrs = {
            str(key): value
            for key, value in dict(resource_attrs or {}).items()
            if key in _RESOURCE_CORRELATION_KEYS and value not in ("", None)
        }

    def filter(self, record: logging.LogRecord) -> bool:
        for key, value in current_trace_correlation_attributes().items():
            setattr(record, key, value)
        for key, value in self._resource_attrs.items():
            setattr(record, key, value)
        return True


def current_trace_correlation_attributes() -> dict[str, Any]:
    """Return the active span IDs as low-cardinality log attributes."""
    try:
        from opentelemetry import trace

        span = trace.get_current_span()
        context = span.get_span_context()
    except Exception:
        return {}

    if not getattr(context, "is_valid", False):
        return {}

    trace_flags = getattr(context, "trace_flags", 0)
    try:
        sampled = bool(int(trace_flags) & 0x01)
    except Exception:
        sampled = False
    return {
        "otel.trace_id": _hex_id(getattr(context, "trace_id", 0), 32),
        "otel.span_id": _hex_id(getattr(context, "span_id", 0), 16),
        "otel.trace_sampled": sampled,
    }


def _hex_id(value: int, width: int) -> str:
    try:
        return format(int(value), f"0{width}x")
    except Exception:
        return ""
