"""SDP span emission from summarized pipeline events."""

from __future__ import annotations

from typing import Any

from opentelemetry import trace
from opentelemetry.trace import StatusCode

from pyspark_otel.sdp.events import (
    _iso_to_ns,
    _SdpFlowSummary,
    _SdpUpdateSummary,
)
from pyspark_otel.sdp.metrics import _SdpMetricRecorder
from pyspark_otel.telemetry_policy import sanitize_telemetry_attributes


class _SdpSpanEmitter:
    """Emit SDP spans from summarized pipeline update and flow events."""

    def __init__(self, tracer, metrics: _SdpMetricRecorder, runtime_ctx: dict[str, Any]):
        self._tracer = tracer
        self._metrics = metrics
        self._runtime_ctx = dict(runtime_ctx)
        self._continuous_batch_end_ns: dict[tuple[str, str], int] = {}

    def emit_continuous_flow_batch(self, event: dict, fp: dict, flow_name: str, update_id: str) -> None:
        attrs: dict[str, Any] = {
            "sdp.flow.name": flow_name,
            "sdp.update.id": update_id,
            "sdp.execution.mode": "CONTINUOUS",
        }
        metrics = fp.get("metrics", {})
        rows = metrics["num_output_rows"] if "num_output_rows" in metrics else None
        if rows is not None:
            attrs["sdp.flow.output_rows"] = rows
        end_ns = _iso_to_ns(event.get("timestamp"))
        self._metrics.record_single_flow_batch(flow_name, rows)
        if end_ns is None:
            return
        batch_key = (update_id, flow_name)
        start_ns = None
        for key in ("start_time", "start_timestamp", "batch_start_time", "batch_start_timestamp"):
            start_ns = _iso_to_ns(fp.get(key))
            if start_ns is not None:
                break
        if start_ns is None:
            start_ns = self._continuous_batch_end_ns.get(batch_key)
        if start_ns is None or start_ns >= end_ns:
            self._continuous_batch_end_ns[batch_key] = end_ns
            return
        span = self._tracer.start_span(
            f"sdp.flow.batch.{flow_name}",
            attributes=attrs,
            start_time=start_ns,
        )
        try:
            span.set_status(StatusCode.OK)
        finally:
            span.end(end_time=end_ns)
            self._continuous_batch_end_ns[batch_key] = end_ns

    def emit_update(
        self,
        update_summary: _SdpUpdateSummary,
        flow_summaries: list[_SdpFlowSummary],
        events: list[dict],
    ) -> None:
        root_attrs: dict[str, Any] = dict(self._runtime_ctx)
        root_attrs["sdp.update.id"] = update_summary.update_id
        if update_summary.pipeline_id:
            root_attrs["sdp.pipeline.id"] = update_summary.pipeline_id
        if update_summary.pipeline_name:
            root_attrs["sdp.pipeline.name"] = update_summary.pipeline_name
        if update_summary.update_type is not None:
            root_attrs["sdp.update.type"] = (
                "FULL_REFRESH" if update_summary.update_type else "REFRESH"
            )
        if update_summary.trigger_type:
            root_attrs["sdp.trigger.type"] = update_summary.trigger_type
        if update_summary.terminal_state:
            root_attrs["sdp.update.result"] = update_summary.terminal_state
        if update_summary.dropped_pending > 0:
            root_attrs["sdp.buffer.events_dropped"] = update_summary.dropped_pending

        start_ns = _iso_to_ns(update_summary.create_ts)
        latest_ns = _iso_to_ns(update_summary.latest_ts)
        terminal_ns = _iso_to_ns(update_summary.terminal_ts)
        end_ns_candidates = [ns for ns in (terminal_ns, latest_ns, start_ns) if ns is not None]
        end_ns = max(end_ns_candidates) if end_ns_candidates else None
        if start_ns is None and end_ns is not None:
            start_ns = end_ns

        root_span = self._tracer.start_span(
            "sdp.pipeline.update",
            attributes=sanitize_telemetry_attributes(root_attrs),
            start_time=start_ns,
        )
        try:
            root_ctx = trace.set_span_in_context(root_span)

            if update_summary.terminal_state == "COMPLETED":
                root_span.set_status(StatusCode.OK)
            elif update_summary.terminal_state in ("FAILED", "CANCELED"):
                root_span.set_status(StatusCode.ERROR, update_summary.terminal_state)

            self._metrics.record_update_duration(
                update_summary.pipeline_id,
                update_summary.pipeline_name,
                start_ns,
                end_ns,
            )
            self.emit_flow_spans(flow_summaries, root_ctx)
            self.emit_error_events(events, root_span)
        finally:
            root_span.end(end_time=end_ns)

    def emit_flow_spans(self, flow_summaries: list[_SdpFlowSummary], parent_ctx) -> None:
        for flow_summary in flow_summaries:
            self.emit_flow_span(flow_summary, parent_ctx)

    def emit_flow_span(self, flow_summary: _SdpFlowSummary, parent_ctx) -> None:
        flow_attrs: dict[str, Any] = {
            "sdp.flow.name": flow_summary.name,
            "sdp.flow.output_rows": flow_summary.output_rows,
            "sdp.flow.backlog_bytes": flow_summary.backlog_bytes,
            "sdp.flow.backlog_files": flow_summary.backlog_files,
            "sdp.data_quality.dropped_records": flow_summary.dq_dropped,
            "sdp.data_quality.warned_records": flow_summary.dq_warned,
        }
        if flow_summary.status:
            flow_attrs["sdp.flow.status"] = flow_summary.status
        if flow_summary.flow_id:
            flow_attrs["sdp.flow.id"] = flow_summary.flow_id
        if flow_summary.source_path:
            flow_attrs["sdp.source_code.path"] = flow_summary.source_path
        if flow_summary.source_line:
            flow_attrs["sdp.source_code.line"] = flow_summary.source_line

        start_ns = _iso_to_ns(flow_summary.start_ts)
        end_ns = _iso_to_ns(flow_summary.end_ts)
        if start_ns is None:
            start_ns = end_ns
        if end_ns is None:
            end_ns = start_ns

        flow_span = self._tracer.start_span(
            f"sdp.flow.{flow_summary.name}",
            context=parent_ctx,
            attributes=sanitize_telemetry_attributes(flow_attrs),
            start_time=start_ns,
        )
        try:
            if flow_summary.status == "COMPLETED":
                flow_span.set_status(StatusCode.OK)
            elif flow_summary.status == "FAILED":
                flow_span.set_status(StatusCode.ERROR, "flow failed")

            for checkpoint in flow_summary.progress_checkpoints:
                cp_ts = _iso_to_ns(checkpoint.timestamp)
                cp_attrs: dict[str, Any] = {}
                metrics = checkpoint.metrics
                if metrics.get("num_output_rows") is not None:
                    cp_attrs["sdp.flow.output_rows"] = metrics["num_output_rows"]
                if metrics.get("backlog_bytes") is not None:
                    cp_attrs["sdp.flow.backlog_bytes"] = metrics["backlog_bytes"]
                if metrics.get("backlog_files") is not None:
                    cp_attrs["sdp.flow.backlog_files"] = metrics["backlog_files"]
                if cp_attrs:
                    flow_span.add_event(
                        "sdp.flow.progress",
                        attributes=sanitize_telemetry_attributes(cp_attrs),
                        timestamp=cp_ts,
                    )

            for expectation in flow_summary.dq_expectations:
                flow_span.add_event(
                    "sdp.data_quality.expectation",
                    attributes=sanitize_telemetry_attributes({
                        "sdp.expectation.name": expectation.name,
                        "sdp.expectation.dataset": expectation.dataset,
                        "sdp.expectation.passed_records": expectation.passed_records,
                        "sdp.expectation.failed_records": expectation.failed_records,
                    }),
                    timestamp=_iso_to_ns(expectation.timestamp),
                )
        finally:
            flow_span.end(end_time=end_ns)
        self._metrics.record_flow_metrics(
            flow_summary.name,
            output_rows=flow_summary.output_rows,
            start_ns=start_ns,
            end_ns=end_ns,
            backlog_bytes=flow_summary.backlog_bytes,
            dq_dropped=flow_summary.dq_dropped,
            dq_warned=flow_summary.dq_warned,
        )

    def emit_error_events(self, events: list[dict], root_span) -> None:
        for event in events:
            level = event.get("level")
            if level not in ("ERROR", "WARN"):
                continue
            message = event.get("message", "")
            error_details = event.get("error", {})
            if error_details:
                message = error_details.get("message", message)
            root_span.add_event(
                f"sdp.{level.lower()}",
                attributes=sanitize_telemetry_attributes({
                    "sdp.event.message": message,
                    "sdp.event.type": event.get("event_type", ""),
                }),
                timestamp=_iso_to_ns(event.get("timestamp")),
            )
