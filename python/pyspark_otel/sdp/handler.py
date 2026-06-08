"""SDP event handler state machine."""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from typing import Any

import pyspark_otel.sdp.sdk as _sdp_sdk
from pyspark_otel.sdp.events import (
    _CONTINUOUS_EXECUTION_MODES,
    _TERMINAL_STATES,
    _flow_name_for_event,
    _iso_to_ns,
    _SdpPendingBuffer,
    _summarize_update_events,
)
from pyspark_otel.sdp.metrics import _SdpMetricRecorder
from pyspark_otel.sdp.spans import _SdpSpanEmitter
from pyspark_otel.telemetry_policy import sanitize_telemetry_attributes

logger = logging.getLogger("pyspark.otel.sdp")
_SDP_LOG_SEVERITY_NAMES = {"ERROR": "ERROR", "WARN": "WARN", "INFO": "INFO"}


def _is_terminal_update_event(event: dict) -> bool:
    return (
        event.get("event_type") == "update_progress"
        and event.get("details", {}).get("update_progress", {}).get("state") in _TERMINAL_STATES
    )


def _has_terminal_update(events: list) -> bool:
    return any(_is_terminal_update_event(event) for event in events)


def _event_log_record(event: dict):
    level = event.get("level", "INFO")
    sev_text = _SDP_LOG_SEVERITY_NAMES.get(level, "INFO")
    sev_num = getattr(_sdp_sdk.SeverityNumber, sev_text)

    origin = event.get("origin", {})
    attrs: dict[str, Any] = {
        "sdp.event.type": event.get("event_type", ""),
    }
    if origin.get("pipeline_id"):
        attrs["sdp.pipeline.id"] = origin["pipeline_id"]
    if origin.get("pipeline_name"):
        attrs["sdp.pipeline.name"] = origin["pipeline_name"]
    if origin.get("update_id"):
        attrs["sdp.update.id"] = origin["update_id"]
    flow_name = origin.get("flow_name")
    if flow_name:
        attrs["sdp.flow.name"] = flow_name

    return _sdp_sdk.LogRecord(
        timestamp=_iso_to_ns(event.get("timestamp")),
        severity_number=sev_num,
        severity_text=sev_text,
        body=json.dumps(event),
        attributes=sanitize_telemetry_attributes(attrs),
        span_id=0,
        trace_id=0,
    )


def _live_progress_values(event: dict):
    if event.get("event_type") != "flow_progress":
        return None
    fp = event.get("details", {}).get("flow_progress", {})
    if fp.get("status") != "RUNNING":
        return None
    metrics = fp.get("metrics", {})
    if not metrics:
        return None
    flow_name = _flow_name_for_event(event)
    if not flow_name:
        return None
    return flow_name, metrics.get("num_output_rows"), metrics.get("backlog_bytes")

# ---------------------------------------------------------------------------
# SdpEventHandler — core trace reconstruction logic
# ---------------------------------------------------------------------------

class SdpEventHandler:
    """Buffers SDP events by update_id, emits OTel traces on terminal state."""

    def __init__(
        self,
        tracer,
        meter,
        runtime_ctx: dict[str, Any] | None = None,
        max_events_per_update: int = 50000,
        terminal_flush_delay_s: float = 1.0,
        otel_logger=None,
        tracer_provider=None,
        meter_provider=None,
        logger_provider=None,
    ):
        self._tracer = tracer
        self._otel_logger = otel_logger
        self._tracer_provider = tracer_provider
        self._meter_provider = meter_provider
        self._logger_provider = logger_provider
        self._runtime_ctx: dict[str, Any] = runtime_ctx or {}
        self._max_events_per_update = max(1000, int(max_events_per_update))
        self._terminal_flush_delay_s = max(0.0, float(terminal_flush_delay_s))
        self._buffer = _SdpPendingBuffer(
            max_events_per_update=self._max_events_per_update,
            terminal_flush_delay_s=self._terminal_flush_delay_s,
            continuous_mode=(
                self._runtime_ctx.get("sdp.execution.mode") in _CONTINUOUS_EXECUTION_MODES
            ),
        )
        self._metrics = _SdpMetricRecorder(meter)
        self._span_emitter = _SdpSpanEmitter(
            self._tracer,
            self._metrics,
            self._runtime_ctx,
        )
    def handle_event(self, event: dict):
        """Process a single SDP event. Called by the event hook."""
        # Emit every raw event as an OTel log record
        self._emit_event_log(event)

        origin = event.get("origin", {})
        update_id = origin.get("update_id")
        if not update_id:
            return

        # Real-time gauge: emit in-progress metrics immediately
        self._record_live_progress(event)

        flush_now = False
        with self._buffer.lock:
            self._buffer.append(
                update_id,
                event,
            )
            flush_now = self._try_emit_locked(update_id)

        # Flush synchronously outside the lock when terminal state is
        # detected.  DLT serverless can SIGKILL the process immediately
        # after the terminal event, so a deferred daemon timer is not
        # reliable.  Doing this outside the lock avoids deadlock since
        # flush() re-acquires the buffer lock.
        if flush_now:
            self.flush()

    def _emit_event_log(self, event: dict):
        """Emit the raw SDP event as an OTel log record."""
        if self._otel_logger is None:
            return
        try:
            self._otel_logger.emit(_event_log_record(event))
        except Exception:
            pass

    def _record_live_progress(self, event: dict):
        """Record live gauge metrics for in-flight flow progress."""
        live_progress = _live_progress_values(event)
        if live_progress is None:
            return
        flow_name, rows, backlog = live_progress
        self._metrics.record_live_progress(flow_name, rows, backlog)

    def flush(self):
        """Force-emit all buffered updates (e.g. on shutdown)."""
        with self._buffer.lock:
            pending_updates = self._buffer.snapshot_all_and_clear()
        for update_id, events in pending_updates.items():
            self._emit_update_trace(update_id, events)
        self._force_flush()

    def _try_emit_locked(self, update_id: str) -> bool:
        """Schedule a terminal emit, or emit continuous batches for non-terminal updates.

        Returns True if the caller should flush synchronously (triggered mode
        with terminal state detected).
        """
        events = self._buffer.events(update_id)
        terminal = _has_terminal_update(events)
        if terminal:
            if self._buffer.continuous_mode:
                # Continuous pipelines live long — use the deferred timer
                # so late-arriving flow metrics are captured.
                self._schedule_terminal_emit_locked(update_id)
                return False
            # Triggered / one-shot pipelines: signal caller to flush
            # synchronously so spans survive process shutdown.
            return True
        elif self._buffer.continuous_mode:
            self._try_emit_continuous_batch(update_id, events)
        return False

    def _schedule_terminal_emit_locked(self, update_id: str):
        """Delay terminal emission briefly to catch late-arriving flow events."""
        existing = self._buffer.pop_timer(update_id)
        if existing is not None:
            existing.cancel()

        timer = threading.Timer(
            self._buffer.terminal_flush_delay_s,
            self._emit_terminal_update,
            args=(update_id,),
        )
        timer.daemon = True
        self._buffer.set_timer(update_id, timer)
        timer.start()

    def _emit_terminal_update(self, update_id: str):
        """Emit a terminal update after the quiet period has elapsed."""
        with self._buffer.lock:
            self._buffer.pop_timer(update_id)
            pending = self._buffer.pending(update_id)
            if pending is None:
                return
            last_event_monotonic = self._buffer.last_event_time(update_id)
            if (
                last_event_monotonic is not None
                and self._buffer.terminal_flush_delay_s > 0
                and (time.monotonic() - last_event_monotonic) < self._buffer.terminal_flush_delay_s
            ):
                self._schedule_terminal_emit_locked(update_id)
                return

            events = list(pending)
            if not _has_terminal_update(events):
                return

            self._buffer.clear_update(update_id)

        self._emit_update_trace(update_id, events)
        self._force_flush()

    def _try_emit_continuous_batch(self, update_id: str, events: list):
        """In continuous mode, emit a span for each completed flow batch."""
        for e in events:
            if e.get("event_type") != "flow_progress":
                continue
            fp = e.get("details", {}).get("flow_progress", {})
            if fp.get("status") != "COMPLETED":
                continue
            flow_name = _flow_name_for_event(e)
            if not flow_name:
                continue
            batch_identity = _flow_batch_identity(e, fp, flow_name)
            if not self._buffer.mark_flow_batch_emitted(update_id, batch_identity):
                continue
            self._span_emitter.emit_continuous_flow_batch(e, fp, flow_name, update_id)

    def _emit_update_trace(self, update_id: str, events: list):
        """Reconstruct the full trace for one pipeline update."""
        update_summary, flow_summaries = _summarize_update_events(
            update_id,
            events,
            dropped_pending=self._buffer.dropped_count(update_id),
        )
        self._span_emitter.emit_update(update_summary, flow_summaries, events)
        self._buffer.clear_update_flow_batches(update_id)

    def _force_flush(self):
        """Force-flush the local TracerProvider, MeterProvider, and LoggerProvider."""
        for attr, name in _sdp_sdk._PROVIDER_ATTRS:
            _sdp_sdk._flush_sdp_provider(getattr(self, attr, None), name, timeout_millis=10000)


def _flow_batch_identity(event: dict, flow_progress: dict, flow_name: str) -> str:
    origin = event.get("origin", {})
    flow_id = (
        flow_progress.get("id")
        or flow_progress.get("flow_id")
        or origin.get("flow_id")
        or ""
    )
    payload = {
        "event_id": event.get("id"),
        "event_sequence": event.get("sequence") or event.get("sequence_number"),
        "origin_flow_id": origin.get("flow_id"),
        "flow_progress": flow_progress,
    }
    payload_digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, default=str, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:16]
    return "|".join(
        str(part or "")
        for part in (
            event.get("timestamp"),
            origin.get("pipeline_id"),
            origin.get("update_id"),
            flow_name,
            flow_id,
            flow_progress.get("status"),
            payload_digest,
        )
    )
