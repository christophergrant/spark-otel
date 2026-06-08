"""Structured Streaming log emission helpers."""

from __future__ import annotations

import json
import logging
import time
from typing import Any

from pyspark_otel._streaming_events import (
    _base_attributes,
    _event_body,
    _progress_attributes,
    _progress_json,
    _terminated_attributes,
    _timestamp_nanos,
    _value,
)

logger = logging.getLogger("pyspark.otel.streaming")

try:
    from opentelemetry._logs import SeverityNumber
    _HAS_OTEL = True
except ImportError:  # pragma: no cover - exercised in minimal environments
    _HAS_OTEL = False

    class SeverityNumber:
        INFO = None
        ERROR = None

def _safe_parse_progress(event):
    """Extract the progress object from an event, handling malformed JSON.

    Uses ``getattr`` first so that ``StreamingQueryProgress`` (which is a
    ``Mapping``) is returned as-is, preserving the ``.observedMetrics``
    property that is not surfaced via the Mapping interface.
    """
    progress = getattr(event, "progress", None) or _value(event, "progress", event)
    if isinstance(progress, str):
        try:
            progress = json.loads(progress)
        except (json.JSONDecodeError, TypeError):
            logger.warning("Malformed progress event JSON — using raw event")
            progress = event
    return progress



class _StreamingLogEmitter:
    def __init__(self, otel_logger):
        self._logger = otel_logger

    def emit_query_started(self, event) -> None:
        self._emit_event(
            event_name="streaming.query.started",
            attributes=_base_attributes(_value(event, "id"), _value(event, "runId"), _value(event, "name")),
            body=_event_body(event, "id", "runId", "name", "timestamp"),
            timestamp=_timestamp_nanos(_value(event, "timestamp")),
        )

    def emit_query_progress(self, progress) -> None:
        self._emit_event(
            event_name="streaming.query.progress",
            attributes=_progress_attributes(progress),
            body=_progress_json(progress),
            timestamp=_timestamp_nanos(_value(progress, "timestamp")),
        )

    def emit_query_idle(self, event) -> None:
        self._emit_event(
            event_name="streaming.query.idle",
            attributes=_base_attributes(_value(event, "id"), _value(event, "runId")),
            body=_event_body(event, "id", "runId", "timestamp"),
            timestamp=_timestamp_nanos(_value(event, "timestamp")),
        )

    def emit_query_terminated(self, event) -> None:
        self._emit_event(
            event_name="streaming.query.terminated",
            attributes=_terminated_attributes(event),
            body=_event_body(event, "id", "runId", "exception"),
            timestamp=time.time_ns(),
            error=bool(_value(event, "exception")),
        )

    def _emit_event(
        self,
        *,
        event_name: str,
        attributes: dict[str, Any],
        body: str,
        timestamp: int,
        error: bool = False,
    ) -> None:
        self._emit(
            body=body,
            severity_number=SeverityNumber.ERROR if error else SeverityNumber.INFO,
            severity_text="ERROR" if error else "INFO",
            attributes=attributes,
            event_name=event_name,
            timestamp=timestamp,
        )

    def _emit(
        self,
        *,
        body: str,
        severity_number,
        severity_text: str,
        attributes: dict[str, Any],
        event_name: str,
        timestamp: int,
    ) -> None:
        if not _HAS_OTEL:
            return
        try:
            self._logger.emit(
                body=body,
                severity_number=severity_number,
                severity_text=severity_text,
                attributes=attributes,
                event_name=event_name,
                timestamp=timestamp,
            )
        except Exception:
            logger.debug("Failed to emit streaming log", exc_info=True)
