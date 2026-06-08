"""SDP event buffering and summary helpers."""

from __future__ import annotations

import datetime
import re
import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Any

_TERMINAL_STATES = frozenset({"COMPLETED", "FAILED", "CANCELED"})
_CONTINUOUS_EXECUTION_MODES = frozenset({"CONTINUOUS", "ENHANCED_CONTINUOUS"})
_ISO_FRACTION_RE = re.compile(
    r"^(?P<prefix>.*T\d{2}:\d{2}:\d{2})(?:\.(?P<fraction>\d+))?(?P<suffix>Z|[+-]\d{2}:?\d{2})?$"
)


class _SdpPendingBuffer:
    """Buffered update state and timer management for SDP events."""

    def __init__(
        self,
        *,
        max_events_per_update: int,
        terminal_flush_delay_s: float,
        continuous_mode: bool,
    ):
        self.max_events_per_update = max_events_per_update
        self.terminal_flush_delay_s = terminal_flush_delay_s
        self.continuous_mode = continuous_mode
        self.pending_updates: dict[str, deque] = {}
        self.dropped_pending_events: dict[str, int] = {}
        self.lock = threading.RLock()
        self.terminal_emit_timers: dict[str, threading.Timer] = {}
        self.last_event_monotonic: dict[str, float] = {}
        self.emitted_flow_batches: dict[str, OrderedDict[str, None]] = {}
        self.flow_batches_lock = threading.Lock()

    def append(self, update_id: str, event: dict) -> None:
        pending = self.pending_updates.setdefault(
            update_id,
            deque(),
        )
        maxlen = pending.maxlen if pending.maxlen is not None else self.max_events_per_update
        if maxlen <= 0:
            self.dropped_pending_events[update_id] = (
                self.dropped_pending_events.get(update_id, 0) + 1
            )
            self.last_event_monotonic[update_id] = time.monotonic()
            return
        if len(pending) >= maxlen:
            self.dropped_pending_events[update_id] = (
                self.dropped_pending_events.get(update_id, 0) + 1
            )
            del pending[_pending_eviction_index(pending)]
        pending.append(event)
        self.last_event_monotonic[update_id] = time.monotonic()

    def events(self, update_id: str) -> list[dict]:
        return list(self.pending_updates.get(update_id, []))

    def pending(self, update_id: str):
        return self.pending_updates.get(update_id)

    def dropped_count(self, update_id: str) -> int:
        return self.dropped_pending_events.get(update_id, 0)

    def pop_timer(self, update_id: str):
        return self.terminal_emit_timers.pop(update_id, None)

    def set_timer(self, update_id: str, timer) -> None:
        self.terminal_emit_timers[update_id] = timer

    def last_event_time(self, update_id: str) -> float | None:
        return self.last_event_monotonic.get(update_id)

    def clear_update(self, update_id: str) -> None:
        self.pending_updates.pop(update_id, None)
        self.dropped_pending_events.pop(update_id, None)
        self.last_event_monotonic.pop(update_id, None)

    def snapshot_all_and_clear(self) -> dict[str, list[dict]]:
        pending_updates = {
            update_id: list(events)
            for update_id, events in self.pending_updates.items()
        }
        for timer in self.terminal_emit_timers.values():
            timer.cancel()
        self.pending_updates.clear()
        self.dropped_pending_events.clear()
        self.terminal_emit_timers.clear()
        self.last_event_monotonic.clear()
        with self.flow_batches_lock:
            self.emitted_flow_batches.clear()
        return pending_updates

    def mark_flow_batch_emitted(self, update_id: str, batch_identity: str) -> bool:
        with self.flow_batches_lock:
            emitted = self.emitted_flow_batches.setdefault(update_id, OrderedDict())
            if batch_identity in emitted:
                return False
            emitted[batch_identity] = None
            max_batches = max(1, self.max_events_per_update)
            while len(emitted) > max_batches:
                emitted.popitem(last=False)
            return True

    def clear_update_flow_batches(self, update_id: str) -> None:
        with self.flow_batches_lock:
            self.emitted_flow_batches.pop(update_id, None)


def _pending_eviction_index(pending: deque) -> int:
    for idx, event in enumerate(pending):
        if not _is_initial_flow_starting_event(event):
            return idx
    return 0


def _is_initial_flow_starting_event(event: dict) -> bool:
    if event.get("event_type") != "flow_progress":
        return False
    fp = event.get("details", {}).get("flow_progress", {})
    return fp.get("status") == "STARTING"


@dataclass(frozen=True)
class _SdpProgressCheckpoint:
    timestamp: str | None
    metrics: dict[str, Any]


@dataclass(frozen=True)
class _SdpExpectationDetail:
    timestamp: str | None
    name: str = ""
    dataset: str = ""
    passed_records: int = 0
    failed_records: int = 0


@dataclass(frozen=True)
class _SdpFlowSummary:
    name: str
    start_ts: str | None = None
    end_ts: str | None = None
    status: str | None = None
    output_rows: int = 0
    backlog_bytes: int = 0
    backlog_files: int = 0
    dq_dropped: int = 0
    dq_warned: int = 0
    source_path: str | None = None
    source_line: Any = None
    flow_id: str | None = None
    progress_checkpoints: tuple[_SdpProgressCheckpoint, ...] = ()
    dq_expectations: tuple[_SdpExpectationDetail, ...] = ()


@dataclass(frozen=True)
class _SdpUpdateSummary:
    update_id: str
    create_ts: str | None = None
    terminal_ts: str | None = None
    latest_ts: str | None = None
    terminal_state: str | None = None
    update_type: bool | None = None
    trigger_type: str | None = None
    pipeline_name: str | None = None
    pipeline_id: str | None = None
    dropped_pending: int = 0


def _flow_name_for_event(event: dict) -> str:
    fp = event.get("details", {}).get("flow_progress", {})
    return fp.get("flow_name") or event.get("origin", {}).get("flow_name") or ""


def _summarize_flow_events(flow_name: str, flow_events: list[dict]) -> _SdpFlowSummary:
    start_ts = None
    end_ts = None
    flow_status = None
    output_rows = 0
    backlog_bytes = 0
    backlog_files = 0
    dq_dropped = 0
    dq_warned = 0
    last_flow_ts = None
    last_metric_ts = None
    source_path = None
    source_line = None
    flow_id = None
    progress_checkpoints: list[_SdpProgressCheckpoint] = []
    dq_expectations: list[_SdpExpectationDetail] = []

    for event in flow_events:
        fp = event.get("details", {}).get("flow_progress", {})
        state = fp.get("status")
        ts = event.get("timestamp")
        if ts:
            last_flow_ts = ts

        if state == "STARTING" and start_ts is None:
            start_ts = ts
        if state:
            flow_status = state
        if state in ("COMPLETED", "FAILED"):
            end_ts = ts
            flow_status = state

        metrics = fp.get("metrics", {})
        if state == "RUNNING" and metrics:
            progress_checkpoints.append(
                _SdpProgressCheckpoint(timestamp=ts, metrics=metrics),
            )
        if metrics.get("num_output_rows") is not None:
            output_rows += metrics["num_output_rows"]
            last_metric_ts = ts
        if metrics.get("backlog_bytes") is not None:
            backlog_bytes = metrics["backlog_bytes"]
            last_metric_ts = ts
        if metrics.get("backlog_files") is not None:
            backlog_files = metrics["backlog_files"]
            last_metric_ts = ts

        dq = fp.get("data_quality", {})
        if dq.get("dropped_records") is not None:
            dq_dropped += dq["dropped_records"]
        if dq.get("warned_records") is not None:
            dq_warned += dq["warned_records"]
        for expectation in dq.get("expectations", []):
            dq_expectations.append(
                _SdpExpectationDetail(
                    timestamp=ts,
                    name=expectation.get("name", ""),
                    dataset=expectation.get("dataset", ""),
                    passed_records=expectation.get("passed_records", 0),
                    failed_records=expectation.get("failed_records", 0),
                )
            )

        origin = event.get("origin", {})
        if origin.get("flow_id"):
            flow_id = origin["flow_id"]
        scl = origin.get("source_code_location", {})
        if scl.get("path"):
            source_path = scl["path"]
        elif origin.get("notebook_path"):
            source_path = origin["notebook_path"]
        if scl.get("line_number"):
            source_line = scl["line_number"]
        elif origin.get("line_number"):
            source_line = origin["line_number"]

    if start_ts is None and flow_events:
        start_ts = flow_events[0].get("timestamp")
    if end_ts is None:
        end_ts = last_metric_ts or last_flow_ts or start_ts

    return _SdpFlowSummary(
        name=flow_name,
        start_ts=start_ts,
        end_ts=end_ts,
        status=flow_status,
        output_rows=output_rows,
        backlog_bytes=backlog_bytes,
        backlog_files=backlog_files,
        dq_dropped=dq_dropped,
        dq_warned=dq_warned,
        source_path=source_path,
        source_line=source_line,
        flow_id=flow_id,
        progress_checkpoints=tuple(progress_checkpoints),
        dq_expectations=tuple(dq_expectations),
    )


def _summarize_update_events(
    update_id: str,
    events: list[dict],
    *,
    dropped_pending: int = 0,
) -> tuple[_SdpUpdateSummary, list[_SdpFlowSummary]]:
    create_ts = None
    terminal_ts = None
    latest_ts = None
    terminal_state = None
    update_type = None
    trigger_type = None
    pipeline_name = None
    pipeline_id = None
    flows: dict[str, list[dict]] = {}

    for event in events:
        etype = event.get("event_type")
        ts = event.get("timestamp")
        if ts:
            latest_ts = ts

        if etype == "create_update":
            create_ts = ts
            cfg = event.get("details", {}).get("create_update", {})
            update_type = cfg.get("full_refresh")
            trigger_type = cfg.get("cause")

        if etype == "user_action":
            trigger_type = trigger_type or "USER_ACTION"

        if etype == "update_progress":
            state = (
                event.get("details", {})
                .get("update_progress", {})
                .get("state")
            )
            if state in _TERMINAL_STATES:
                terminal_ts = ts
                terminal_state = state

        if etype == "flow_progress":
            flow_name = _flow_name_for_event(event)
            if flow_name:
                flows.setdefault(flow_name, []).append(event)

        if not pipeline_name:
            pipeline_name = event.get("origin", {}).get("pipeline_name")
        if not pipeline_id:
            pipeline_id = event.get("origin", {}).get("pipeline_id")

    return (
        _SdpUpdateSummary(
            update_id=update_id,
            create_ts=create_ts,
            terminal_ts=terminal_ts,
            latest_ts=latest_ts,
            terminal_state=terminal_state,
            update_type=update_type,
            trigger_type=trigger_type,
            pipeline_name=pipeline_name,
            pipeline_id=pipeline_id,
            dropped_pending=dropped_pending,
        ),
        [_summarize_flow_events(flow_name, flow_events) for flow_name, flow_events in flows.items()],
    )



def _iso_to_ns(ts: str | None) -> int | None:
    """Convert ISO-8601 timestamp string to nanoseconds since epoch."""
    if not ts:
        return None
    clean = str(ts).strip()
    match = _ISO_FRACTION_RE.match(clean)
    fraction_ns: int | None = None
    if match is not None and match.group("fraction") is not None:
        fraction = match.group("fraction")
        fraction_ns = int((fraction + "0" * 9)[:9])
        suffix = match.group("suffix") or ""
        clean = f"{match.group('prefix')}{suffix}"
    clean = clean.replace("Z", "+00:00")
    try:
        dt = datetime.datetime.fromisoformat(clean)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        dt = dt.astimezone(datetime.timezone.utc)
        epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
        delta = dt - epoch
        ns = (delta.days * 86_400 + delta.seconds) * 1_000_000_000
        ns += delta.microseconds * 1_000
        if fraction_ns is not None:
            ns += fraction_ns
        return ns
    except Exception:
        return None
