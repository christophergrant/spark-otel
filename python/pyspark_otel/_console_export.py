"""Shared stdout console exporters for local and notebook debugging."""

from __future__ import annotations

import json
import sys
from typing import Any, TextIO


def _line(value: str) -> str:
    text = str(value or "")
    return text if text.endswith("\n") else text + "\n"


def _json_line(item: Any) -> str:
    to_json = getattr(item, "to_json", None)
    if callable(to_json):
        try:
            payload = to_json(indent=None)
        except TypeError:
            payload = to_json()
        try:
            return _line(json.dumps(json.loads(payload), separators=(",", ":"), sort_keys=True))
        except Exception:
            return _line(payload)
    return _line(str(item))


def build_console_span_exporter(*, out: TextIO | None = None):
    """Return a span exporter that writes one compact JSON object per line."""
    from opentelemetry.sdk.trace.export import ConsoleSpanExporter

    return ConsoleSpanExporter(out=out or sys.stdout, formatter=_json_line)


def build_console_metric_exporter(
    *,
    out: TextIO | None = None,
    preferred_temporality: dict[type, Any] | None = None,
    preferred_aggregation: dict[type, Any] | None = None,
):
    """Return a metric exporter that writes one compact JSON object per export."""
    from opentelemetry.sdk.metrics.export import ConsoleMetricExporter

    return ConsoleMetricExporter(
        out=out or sys.stdout,
        formatter=_json_line,
        preferred_temporality=preferred_temporality,
        preferred_aggregation=preferred_aggregation,
    )


def build_console_log_exporter(*, out: TextIO | None = None):
    """Return a log exporter that writes one compact JSON object per line."""
    try:
        from opentelemetry.sdk._logs.export import ConsoleLogRecordExporter
    except ImportError:  # pragma: no cover - older OTel SDK compatibility
        from opentelemetry.sdk._logs.export import ConsoleLogExporter as ConsoleLogRecordExporter

    return ConsoleLogRecordExporter(out=out or sys.stdout, formatter=_json_line)
