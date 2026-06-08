"""SDP metric instrument ownership."""

from __future__ import annotations

from typing import Any

_SDP_METRIC_INSTRUMENTS = (
    ("_output_rows", "create_counter", "sdp.flow.output_rows", "Total output rows per flow", ""),
    ("_flow_duration", "create_histogram", "sdp.flow.duration_ms", "Flow execution duration in milliseconds", "ms"),
    (
        "_update_duration",
        "create_histogram",
        "sdp.pipeline.update_duration_ms",
        "Pipeline update duration in milliseconds",
        "ms",
    ),
    (
        "_dq_dropped",
        "create_counter",
        "sdp.data_quality.dropped_records",
        "Records dropped by data quality expectations",
        "",
    ),
    (
        "_dq_warned",
        "create_counter",
        "sdp.data_quality.warned_records",
        "Records warned by data quality expectations",
        "",
    ),
    ("_backlog", "create_gauge", "sdp.flow.backlog_bytes", "Flow backlog in bytes", "By"),
    (
        "_in_progress_rows",
        "create_gauge",
        "sdp.flow.in_progress_rows",
        "Rows produced so far in the current batch (live)",
        "",
    ),
)


class _SdpMetricRecorder:
    """Own the SDP metric instruments and common recording helpers."""

    _output_rows: Any
    _flow_duration: Any
    _update_duration: Any
    _dq_dropped: Any
    _dq_warned: Any
    _backlog: Any
    _in_progress_rows: Any

    def __init__(self, meter):
        for attr, factory, name, description, unit in _SDP_METRIC_INSTRUMENTS:
            kwargs = {"description": description}
            if unit:
                kwargs["unit"] = unit
            setattr(self, attr, getattr(meter, factory)(name, **kwargs) if meter is not None else None)

    def record_live_progress(self, flow_name: str, rows, backlog) -> None:
        attrs = {"sdp.flow.name": flow_name}
        if rows is not None and self._in_progress_rows is not None:
            self._in_progress_rows.set(rows, attrs)
        if backlog is not None and self._backlog is not None:
            self._backlog.set(backlog, attrs)

    def record_single_flow_batch(self, flow_name: str, rows) -> None:
        if self._output_rows is not None and rows is not None:
            self._output_rows.add(rows, {"sdp.flow.name": flow_name})

    def record_update_duration(
        self,
        pipeline_id: str | None,
        pipeline_name: str | None,
        start_ns: int | None,
        end_ns: int | None,
    ) -> None:
        if start_ns is None or end_ns is None or end_ns < start_ns or self._update_duration is None:
            return
        duration_ms = (end_ns - start_ns) / 1_000_000
        metric_attrs: dict[str, Any] = {}
        if pipeline_id:
            metric_attrs["sdp.pipeline.id"] = pipeline_id
        if pipeline_name:
            metric_attrs["sdp.pipeline.name"] = pipeline_name
        self._update_duration.record(duration_ms, metric_attrs)

    def record_flow_metrics(
        self,
        flow_name: str,
        *,
        output_rows: int,
        start_ns: int | None,
        end_ns: int | None,
        backlog_bytes: int,
        dq_dropped: int,
        dq_warned: int,
    ) -> None:
        metric_attrs = {"sdp.flow.name": flow_name}
        if self._output_rows is not None and output_rows is not None:
            self._output_rows.add(output_rows, metric_attrs)
        if (
            self._flow_duration is not None
            and start_ns is not None
            and end_ns is not None
            and end_ns >= start_ns
        ):
            duration_ms = (end_ns - start_ns) / 1_000_000
            self._flow_duration.record(duration_ms, metric_attrs)
        if self._backlog is not None:
            self._backlog.set(backlog_bytes, metric_attrs)
        if self._dq_dropped and dq_dropped:
            self._dq_dropped.add(dq_dropped, metric_attrs)
        if self._dq_warned and dq_warned:
            self._dq_warned.add(dq_warned, metric_attrs)
