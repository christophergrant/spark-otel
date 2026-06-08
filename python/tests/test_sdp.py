"""Tests for pyspark_otel.sdp — SDP event hook → OTel trace reconstructor."""

import sys
import time
from collections import deque
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from opentelemetry import trace
from opentelemetry.trace import StatusCode

import pyspark_otel.readstream as readstream_mod
import pyspark_otel.sdp.config as sdp_config_mod
import pyspark_otel.sdp.handler as sdp_handler_mod
import pyspark_otel.sdp.lifecycle as sdp_lifecycle_mod
import pyspark_otel.sdp.sdk as sdp_sdk_mod
import pyspark_otel.streaming as streaming_mod
from pyspark_otel.config import DatabricksTables, OtelAuthConfig, OtelConfig
from pyspark_otel.sdp.config import _resolve_sdp_config
from pyspark_otel.sdp.events import (
    _iso_to_ns,
    _SdpFlowSummary,
    _SdpPendingBuffer,
    _SdpProgressCheckpoint,
    _SdpUpdateSummary,
)
from pyspark_otel.sdp.handler import SdpEventHandler
from pyspark_otel.sdp.lifecycle import instrument_sdp, stop_sdp
from pyspark_otel.sdp.metrics import _SdpMetricRecorder
from pyspark_otel.sdp.spans import _SdpSpanEmitter
from tests.fakes import FakeSparkSession


def _make_event(event_type, timestamp, update_id="upd-1", details=None,
                origin_extra=None, level=None, message=None, error=None):
    origin = {"update_id": update_id, "pipeline_name": "test_pipeline",
              "pipeline_id": "pipe-abc"}
    if origin_extra:
        origin.update(origin_extra)
    e = {
        "event_type": event_type,
        "timestamp": timestamp,
        "origin": origin,
        "details": details or {},
    }
    if level:
        e["level"] = level
    if message:
        e["message"] = message
    if error:
        e["error"] = error
    return e


def _create_update_event(ts="2024-01-15T10:00:00.000Z", update_id="upd-1",
                         full_refresh=False, cause="USER_ACTION"):
    return _make_event(
        "create_update", ts, update_id,
        details={"create_update": {"full_refresh": full_refresh, "cause": cause}},
    )


def _update_progress_event(state, ts, update_id="upd-1"):
    return _make_event(
        "update_progress", ts, update_id,
        details={"update_progress": {"state": state}},
    )


def _flow_progress_event(flow_name, status, ts, update_id="upd-1",
                         num_output_rows=0, backlog_bytes=0,
                         dq_dropped=0, dq_warned=0,
                         notebook_path=None, line_number=None,
                         flow_id=None):
    origin_extra = {"flow_name": flow_name}
    if flow_id:
        origin_extra["flow_id"] = flow_id
    if notebook_path or line_number:
        scl = {}
        if notebook_path:
            scl["path"] = notebook_path
        if line_number:
            scl["line_number"] = line_number
        origin_extra["source_code_location"] = scl

    metrics = {}
    if num_output_rows:
        metrics["num_output_rows"] = num_output_rows
    if backlog_bytes:
        metrics["backlog_bytes"] = backlog_bytes

    dq = {}
    if dq_dropped:
        dq["dropped_records"] = dq_dropped
    if dq_warned:
        dq["warned_records"] = dq_warned

    details = {"flow_progress": {
        "status": status,
        "flow_name": flow_name,
        "metrics": metrics,
        "data_quality": dq,
    }}
    return _make_event(
        "flow_progress", ts, update_id,
        details=details, origin_extra=origin_extra,
    )


def _minimal_update_events(update_id="upd-1"):
    return [
        _create_update_event(ts="2024-01-15T10:00:00.000Z", update_id=update_id),
        _update_progress_event("RUNNING", "2024-01-15T10:00:01.000Z", update_id),
        _flow_progress_event(
            "catalog.schema.users", "STARTING",
            "2024-01-15T10:00:02.000Z", update_id,
        ),
        _flow_progress_event(
            "catalog.schema.users", "COMPLETED",
            "2024-01-15T10:00:04.300Z", update_id,
            num_output_rows=124509, backlog_bytes=0,
            notebook_path="/path/to/notebook.py", line_number=8,
            flow_id="flow-abc",
        ),
        _update_progress_event("COMPLETED", "2024-01-15T10:00:05.000Z", update_id),
    ]


def _make_meter():
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    reader = InMemoryMetricReader()
    meter_provider = MeterProvider(metric_readers=[reader])
    return meter_provider, meter_provider.get_meter("test.sdp"), reader


def _make_handler(otel_env=None, **kwargs):
    _meter_provider, meter, reader = _make_meter()
    handler = SdpEventHandler(
        tracer=kwargs.pop("tracer", trace.get_tracer("test.sdp")),
        meter=kwargs.pop("meter", meter),
        **kwargs,
    )
    return handler, reader


def _span_named(otel_env, name):
    return [span for span in otel_env.get_finished_spans() if span.name == name][0]


def _flow_spans(otel_env):
    return [span for span in otel_env.get_finished_spans() if span.name.startswith("sdp.flow.")]


def _metric_names(reader):
    metrics_data = reader.get_metrics_data()
    return {
        metric.name
        for resource_metrics in metrics_data.resource_metrics
        for scope_metrics in resource_metrics.scope_metrics
        for metric in scope_metrics.metrics
    }


def test_reimport_otel_sdk_refreshes_module_globals(monkeypatch):
    monkeypatch.setattr(sdp_sdk_mod, "_HAS_OTEL", False)
    monkeypatch.setattr(sdp_sdk_mod, "_HAS_OTEL_LOGS", False)

    sdp_sdk_mod._reimport_otel_sdk()

    assert sdp_sdk_mod._HAS_OTEL is True
    assert sdp_sdk_mod.TracerProvider is not None
    assert sdp_sdk_mod.MeterProvider is not None


def test_heartbeat_records_active_streams_and_emits_log(monkeypatch):
    captured = {}
    emitted = []

    class _Meter:
        def create_observable_gauge(self, name, *, description, callbacks):
            captured["gauge"] = (name, description)
            captured["callback"] = callbacks[0]

    class _Streams:
        @property
        def active(self):
            return [
                SimpleNamespace(name="catalog.schema.flow", id="unused"),
                SimpleNamespace(name="", id="query-2"),
            ]

    class _OtelLogger:
        def emit(self, record):
            emitted.append(record)

    monkeypatch.setattr(sdp_sdk_mod, "_HAS_OTEL_LOGS", True)
    monkeypatch.setattr(sdp_sdk_mod, "SeverityNumber", SimpleNamespace(INFO="INFO", WARN="WARN", ERROR="ERROR"))
    monkeypatch.setattr(sdp_sdk_mod, "LogRecord", lambda **kwargs: kwargs)

    sdp_lifecycle_mod._start_heartbeat(
        spark=SimpleNamespace(streams=_Streams()),
        meter=_Meter(),
        otel_logger=_OtelLogger(),
        interval_s=0.01,
        service_name="svc",
        runtime_ctx={"sdp.pipeline.id": "pipe-1", "sdp.pipeline.name": "pipeline"},
    )
    try:
        time.sleep(0.03)
    finally:
        sdp_lifecycle_mod._stop_heartbeat(join_timeout_s=0.2)

    observations = captured["callback"](None)

    assert captured["gauge"][0] == "sdp.heartbeat.active_streams"
    assert {obs.attributes["spark.streaming.query.name"] for obs in observations} == {
        "catalog.schema.flow",
        "query-2",
    }
    assert emitted
    assert emitted[-1]["attributes"]["sdp.heartbeat.active_stream_count"] == 2
    assert '"active_count": 2' in emitted[-1]["body"]


def test_heartbeat_evicts_terminated_streams_from_observable_gauge(monkeypatch):
    captured = {}

    class _Meter:
        def create_observable_gauge(self, _name, *, description, callbacks):
            captured["callback"] = callbacks[0]

    class _Streams:
        def __init__(self):
            self.calls = 0

        @property
        def active(self):
            self.calls += 1
            if self.calls == 1:
                return [SimpleNamespace(name="catalog.schema.once", id="unused")]
            return []

    monkeypatch.setattr(sdp_sdk_mod, "_HAS_OTEL_LOGS", False)

    sdp_lifecycle_mod._start_heartbeat(
        spark=SimpleNamespace(streams=_Streams()),
        meter=_Meter(),
        otel_logger=None,
        interval_s=0.01,
        service_name="svc",
        runtime_ctx={},
    )
    try:
        time.sleep(0.06)
        observations = captured["callback"](None)
    finally:
        sdp_lifecycle_mod._stop_heartbeat(join_timeout_s=0.2)

    assert observations == []


def test_extract_jvm_context_reads_pipeline_and_update_fields():
    update_ctx = SimpleNamespace(
        getUpdateId=lambda: SimpleNamespace(get=lambda: "upd-jvm"),
        getExecutionMode=lambda: SimpleNamespace(name=lambda: "CONTINUOUS"),
    )
    pipeline = SimpleNamespace(getName=lambda: "pipeline-jvm", getUpdateContext=lambda: update_ctx)
    jvm = SimpleNamespace(
        com=SimpleNamespace(
            databricks=SimpleNamespace(
                pipelines=SimpleNamespace(Pipeline=SimpleNamespace(getActiveContextPipeline=lambda: pipeline)),
            ),
        ),
    )
    ctx = {}

    sdp_config_mod._extract_jvm_context(SimpleNamespace(_jvm=jvm), ctx)

    assert ctx == {
        "sdp.pipeline.name": "pipeline-jvm",
        "sdp.update.id": "upd-jvm",
        "sdp.execution.mode": "CONTINUOUS",
    }


def test_emit_event_log_maps_severity_and_origin_attrs(monkeypatch):
    emitted = []

    monkeypatch.setattr(sdp_sdk_mod, "SeverityNumber", SimpleNamespace(INFO="INFO", WARN="WARN", ERROR="ERROR"))
    monkeypatch.setattr(sdp_sdk_mod, "LogRecord", lambda **kwargs: kwargs)

    handler = SdpEventHandler(
        tracer=None,
        meter=None,
        otel_logger=SimpleNamespace(emit=emitted.append),
    )
    handler._emit_event_log(
        _make_event(
            "flow_progress",
            "2024-01-15T10:00:00.000Z",
            level="ERROR",
            origin_extra={"flow_name": "catalog.schema.flow"},
        )
    )

    record = emitted[0]
    assert record["severity_number"] == "ERROR"
    assert record["severity_text"] == "ERROR"
    assert record["attributes"]["sdp.flow.name"] == "catalog.schema.flow"
    assert record["attributes"]["sdp.pipeline.id"] == "pipe-abc"


def test_sdp_extra_exporters_are_planned_before_provider_construction(monkeypatch):
    built = []
    span_processors = []
    log_processors = []

    class _MetricReader:
        def __init__(self, exporter):
            self.exporter = exporter

    class _MeterProvider:
        def __init__(self, *, resource, metric_readers):
            self.resource = resource
            self.metric_readers = metric_readers

    tracer_provider = SimpleNamespace(add_span_processor=span_processors.append)
    logger_provider = SimpleNamespace(add_log_record_processor=log_processors.append)

    def _build(plan):
        built.append((plan.signal, plan.endpoint, plan.protocol, dict(plan.headers), plan.timeout))
        return f"{plan.signal}-exporter", plan.endpoint

    monkeypatch.setattr(sdp_sdk_mod, "_HAS_OTEL", True)
    monkeypatch.setattr(sdp_sdk_mod, "_HAS_OTEL_LOGS", True)
    monkeypatch.setattr(sdp_sdk_mod, "build_otlp_exporter_from_plan", _build)
    monkeypatch.setattr(sdp_sdk_mod, "TracerProvider", lambda resource: tracer_provider)
    monkeypatch.setattr(sdp_sdk_mod, "LoggerProvider", lambda resource: logger_provider)
    monkeypatch.setattr(sdp_sdk_mod, "SimpleSpanProcessor", lambda exporter: SimpleNamespace(exporter=exporter))
    monkeypatch.setattr(sdp_sdk_mod, "PeriodicExportingMetricReader", _MetricReader)
    monkeypatch.setattr(sdp_sdk_mod, "MeterProvider", _MeterProvider)
    monkeypatch.setattr(sdp_sdk_mod, "SimpleLogRecordProcessor", lambda exporter: SimpleNamespace(exporter=exporter))
    monkeypatch.setattr(
        "pyspark_otel._otel_scope.get_logger_from_provider",
        lambda provider, name: SimpleNamespace(provider=provider, name=name),
    )

    extra = [
        {"headers": {"x-skip": "missing-endpoint"}},
        {
            "endpoint": "https://collector.example.com/otel",
            "headers": {"x-tenant": "acme"},
            "signals": ["traces", "metrics", "logs"],
        },
    ]

    meter_provider = None
    for builder, table in (
        (sdp_sdk_mod._build_sdp_tracer_provider, "main.otel.otel_spans"),
        (sdp_sdk_mod._build_sdp_meter_provider, "main.otel.otel_metrics"),
        (sdp_sdk_mod._build_sdp_logger_provider, "main.otel.otel_logs"),
    ):
        provider = builder(
            object(),
            "https://workspace/api/2.0/otel",
            "http/protobuf",
            {"Authorization": "Bearer token"},
            table,
            None,
            None,
            extra,
        )
        if table.endswith("otel_metrics"):
            meter_provider = provider

    def primary(signal, table):
        return (
            signal,
            "https://workspace/api/2.0/otel",
            "http/protobuf",
            {"Authorization": "Bearer token", "X-Databricks-UC-Table-Name": table},
            10,
        )

    def fanout(signal):
        return (signal, "https://collector.example.com/otel", "http/protobuf", {"x-tenant": "acme"}, 10)

    assert built == [
        primary("traces", "main.otel.otel_spans"),
        fanout("traces"),
        primary("metrics", "main.otel.otel_metrics"),
        fanout("metrics"),
        primary("logs", "main.otel.otel_logs"),
        fanout("logs"),
    ]
    assert [processor.exporter for processor in span_processors] == ["traces-exporter", "traces-exporter"]
    assert [reader.exporter for reader in meter_provider.metric_readers] == ["metrics-exporter", "metrics-exporter"]
    assert [processor.exporter for processor in log_processors] == ["logs-exporter", "logs-exporter"]


def test_sdp_refreshing_metric_exporter_exposes_reader_preferences(monkeypatch):
    built_headers = []

    class _AuthProvider:
        def headers(self):
            return {"Authorization": "Bearer fresh"}

    class _MetricExporter:
        _preferred_temporality = {"counter": "delta"}
        _preferred_aggregation = {"counter": "sum"}

        def export(self, *_args, **_kwargs):
            return None

        def shutdown(self):
            return None

    class _MetricReader:
        def __init__(self, exporter):
            self.exporter = exporter
            self.temporality = exporter._preferred_temporality
            self.aggregation = exporter._preferred_aggregation

    class _MeterProvider:
        def __init__(self, *, resource, metric_readers):
            self.resource = resource
            self.metric_readers = metric_readers

    def _build(plan):
        built_headers.append(dict(plan.headers))
        return _MetricExporter(), plan.endpoint

    monkeypatch.setattr(sdp_sdk_mod, "build_otlp_exporter_from_plan", _build)
    monkeypatch.setattr(sdp_sdk_mod, "PeriodicExportingMetricReader", _MetricReader)
    monkeypatch.setattr(sdp_sdk_mod, "MeterProvider", _MeterProvider)

    provider = sdp_sdk_mod._build_sdp_meter_provider(
        object(),
        "https://workspace/api/2.0/otel",
        "http/protobuf",
        {},
        "main.otel.otel_metrics",
        _AuthProvider(),
        None,
        [],
    )

    assert provider is not None
    reader = provider.metric_readers[0]
    assert reader.temporality == {"counter": "delta"}
    assert reader.aggregation == {"counter": "sum"}
    assert built_headers[0]["Authorization"] == "Bearer fresh"
    assert built_headers[0]["X-Databricks-UC-Table-Name"] == "main.otel.otel_metrics"


def test_shutdown_sdp_providers_flushes_and_swallows_provider_errors(monkeypatch):
    calls = []

    class _Provider:
        def __init__(self, name, fail=False):
            self.name = name
            self.fail = fail

        def force_flush(self, timeout_millis):
            calls.append((self.name, "flush", timeout_millis))

        def shutdown(self):
            calls.append((self.name, "shutdown"))
            if self.fail:
                raise RuntimeError("shutdown failed")

    monkeypatch.setattr(sdp_sdk_mod, "_HAS_OTEL", True)
    monkeypatch.setattr(
        sdp_lifecycle_mod,
        "_active_handler",
        SimpleNamespace(
            _tracer_provider=_Provider("traces"),
            _meter_provider=_Provider("metrics", fail=True),
            _logger_provider=_Provider("logs"),
        ),
    )

    sdp_lifecycle_mod._shutdown_sdp_providers_locked()

    assert calls == [
        ("traces", "flush", 5000),
        ("traces", "shutdown"),
        ("metrics", "flush", 5000),
        ("metrics", "shutdown"),
        ("logs", "flush", 5000),
        ("logs", "shutdown"),
    ]


def test_teardown_active_handler_flushes_shutdowns_and_clears_handler(monkeypatch):
    calls = []
    handler = SimpleNamespace(flush=lambda: calls.append("flush"))

    monkeypatch.setattr(sdp_lifecycle_mod, "_active_handler", handler)
    monkeypatch.setattr(sdp_lifecycle_mod, "_shutdown_sdp_providers_locked", lambda: calls.append("shutdown"))

    sdp_lifecycle_mod._teardown_active_handler_locked()

    assert calls == ["flush", "shutdown"]
    assert sdp_lifecycle_mod._active_handler is None


def test_stop_sdp_unregisters_atexit_callback(monkeypatch):
    registered = []
    unregistered = []

    monkeypatch.setattr(sdp_lifecycle_mod.atexit, "register", lambda callback: registered.append(callback))
    monkeypatch.setattr(sdp_lifecycle_mod.atexit, "unregister", lambda callback: unregistered.append(callback))
    monkeypatch.setattr(sdp_lifecycle_mod, "_stop_heartbeat", lambda: None)
    monkeypatch.setattr(sdp_lifecycle_mod, "_uninstrument_sdp_streaming", lambda: None)
    monkeypatch.setattr(sdp_lifecycle_mod, "_teardown_active_handler_locked", lambda: None)
    sdp_lifecycle_mod._atexit_registered = False

    sdp_lifecycle_mod._register_stop_sdp_atexit()
    sdp_lifecycle_mod.stop_sdp()

    assert registered == [sdp_lifecycle_mod.stop_sdp]
    assert unregistered == [sdp_lifecycle_mod.stop_sdp]
    assert sdp_lifecycle_mod._atexit_registered is False


def test_record_live_progress_only_records_running_flow_metrics():
    recorded = []
    handler = SdpEventHandler(tracer=None, meter=None)
    handler._metrics.record_live_progress = lambda *args: recorded.append(args)

    handler._record_live_progress({"event_type": "system"})
    handler._record_live_progress(_flow_progress_event("flow", "COMPLETED", "2024-01-15T10:00:00Z"))
    handler._record_live_progress(
        _flow_progress_event(
            "flow",
            "RUNNING",
            "2024-01-15T10:00:00Z",
            num_output_rows=12,
            backlog_bytes=34,
        )
    )

    assert recorded == [("flow", 12, 34)]


def test_emit_terminal_update_emits_after_quiet_period_and_flushes(monkeypatch):
    emitted = []
    flushed = []
    handler = SdpEventHandler(tracer=None, meter=None, terminal_flush_delay_s=0.0)
    handler._emit_update_trace = lambda update_id, events: emitted.append((update_id, list(events)))
    handler._force_flush = lambda: flushed.append("flush")
    handler._buffer.pending_updates["upd-1"] = deque(
        [
            _create_update_event(update_id="upd-1"),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:01Z", update_id="upd-1"),
        ]
    )

    handler._emit_terminal_update("upd-1")

    assert emitted[0][0] == "upd-1"
    assert len(emitted[0][1]) == 2
    assert flushed == ["flush"]
    assert handler._buffer.pending("upd-1") is None


def test_emit_terminal_update_reschedules_when_late_events_are_still_arriving(monkeypatch):
    scheduled = []
    handler = SdpEventHandler(tracer=None, meter=None, terminal_flush_delay_s=10.0)
    handler._schedule_terminal_emit_locked = lambda update_id: scheduled.append(update_id)
    handler._buffer.pending_updates["upd-1"] = deque(
        [_update_progress_event("COMPLETED", "2024-01-15T10:00:01Z", update_id="upd-1")]
    )
    handler._buffer.last_event_monotonic["upd-1"] = 95.0
    monkeypatch.setattr(sdp_handler_mod.time, "monotonic", lambda: 100.0)

    handler._emit_terminal_update("upd-1")

    assert scheduled == ["upd-1"]
    assert handler._buffer.pending("upd-1") is not None


def test_emit_terminal_update_ignores_missing_or_non_terminal_pending_update():
    handler = SdpEventHandler(tracer=None, meter=None, terminal_flush_delay_s=0.0)
    handler._emit_update_trace = lambda *_args: pytest.fail("should not emit")

    handler._emit_terminal_update("missing")
    handler._buffer.pending_updates["upd-1"] = deque([_update_progress_event("RUNNING", "2024-01-15T10:00:01Z")])
    handler._emit_terminal_update("upd-1")


def test_try_emit_continuous_batch_emits_each_new_completed_batch_once():
    emitted = []
    handler = SdpEventHandler(
        tracer=None,
        meter=None,
        runtime_ctx={"sdp.execution.mode": "CONTINUOUS"},
    )
    handler._span_emitter.emit_continuous_flow_batch = lambda event, fp, flow_name, update_id: emitted.append(
        (event, fp, flow_name, update_id)
    )
    events = [
        {"event_type": "system"},
        _flow_progress_event("flow-a", "RUNNING", "2024-01-15T10:00:00Z", update_id="upd-1"),
        _make_event(
            "flow_progress",
            "2024-01-15T10:00:01Z",
            update_id="upd-1",
            details={"flow_progress": {"status": "COMPLETED"}},
        ),
        _flow_progress_event("flow-a", "COMPLETED", "2024-01-15T10:00:02Z", update_id="upd-1"),
    ]

    handler._try_emit_continuous_batch("upd-1", events)
    handler._try_emit_continuous_batch("upd-1", events)

    assert [(flow_name, update_id) for _event, _fp, flow_name, update_id in emitted] == [("flow-a", "upd-1")]


def test_try_emit_continuous_batch_dedupes_by_event_identity_not_count():
    emitted = []
    handler = SdpEventHandler(
        tracer=None,
        meter=None,
        runtime_ctx={"sdp.execution.mode": "CONTINUOUS"},
    )
    handler._span_emitter.emit_continuous_flow_batch = lambda event, fp, flow_name, update_id: emitted.append(
        (event, fp, flow_name, update_id)
    )
    completed = _flow_progress_event("flow-a", "COMPLETED", "2024-01-15T10:00:02Z", update_id="upd-1")
    replayed = _flow_progress_event("flow-a", "COMPLETED", "2024-01-15T10:00:02Z", update_id="upd-1")
    next_batch = _flow_progress_event("flow-a", "COMPLETED", "2024-01-15T10:00:03Z", update_id="upd-1")

    handler._try_emit_continuous_batch("upd-1", [completed])
    handler._try_emit_continuous_batch("upd-1", [replayed])
    handler._try_emit_continuous_batch("upd-1", [next_batch])

    assert [(flow_name, event["timestamp"]) for event, _fp, flow_name, _update_id in emitted] == [
        ("flow-a", "2024-01-15T10:00:02Z"),
        ("flow-a", "2024-01-15T10:00:03Z"),
    ]


def test_try_emit_continuous_batch_distinguishes_origin_flow_ids_at_same_timestamp():
    emitted = []
    handler = SdpEventHandler(
        tracer=None,
        meter=None,
        runtime_ctx={"sdp.execution.mode": "CONTINUOUS"},
    )
    handler._span_emitter.emit_continuous_flow_batch = lambda event, fp, flow_name, update_id: emitted.append(
        (event, fp, flow_name, update_id)
    )

    first = _flow_progress_event(
        "flow-a",
        "COMPLETED",
        "2024-01-15T10:00:02Z",
        update_id="upd-1",
        flow_id="flow-1",
    )
    same_flow_replay = _flow_progress_event(
        "flow-a",
        "COMPLETED",
        "2024-01-15T10:00:02Z",
        update_id="upd-1",
        flow_id="flow-1",
    )
    next_flow = _flow_progress_event(
        "flow-a",
        "COMPLETED",
        "2024-01-15T10:00:02Z",
        update_id="upd-1",
        flow_id="flow-2",
    )

    handler._try_emit_continuous_batch("upd-1", [first])
    handler._try_emit_continuous_batch("upd-1", [same_flow_replay])
    handler._try_emit_continuous_batch("upd-1", [next_flow])

    assert [event["origin"]["flow_id"] for event, _fp, _flow_name, _update_id in emitted] == [
        "flow-1",
        "flow-2",
    ]


def test_try_emit_continuous_batch_distinguishes_payloads_at_same_timestamp():
    emitted = []
    handler = SdpEventHandler(
        tracer=None,
        meter=None,
        runtime_ctx={"sdp.execution.mode": "CONTINUOUS"},
    )
    handler._span_emitter.emit_continuous_flow_batch = lambda event, fp, flow_name, update_id: emitted.append(
        (event, fp, flow_name, update_id)
    )

    first = _flow_progress_event(
        "flow-a",
        "COMPLETED",
        "2024-01-15T10:00:02Z",
        update_id="upd-1",
        num_output_rows=1,
    )
    replayed = _flow_progress_event(
        "flow-a",
        "COMPLETED",
        "2024-01-15T10:00:02Z",
        update_id="upd-1",
        num_output_rows=1,
    )
    next_batch = _flow_progress_event(
        "flow-a",
        "COMPLETED",
        "2024-01-15T10:00:02Z",
        update_id="upd-1",
        num_output_rows=2,
    )

    handler._try_emit_continuous_batch("upd-1", [first])
    handler._try_emit_continuous_batch("upd-1", [replayed])
    handler._try_emit_continuous_batch("upd-1", [next_batch])

    assert [
        event["details"]["flow_progress"]["metrics"]["num_output_rows"]
        for event, _fp, _flow_name, _update_id in emitted
    ] == [1, 2]


def test_try_emit_continuous_batch_keeps_bounded_compact_dedupe_keys():
    emitted = []
    handler = SdpEventHandler(
        tracer=None,
        meter=None,
        runtime_ctx={"sdp.execution.mode": "CONTINUOUS"},
    )
    handler._buffer.max_events_per_update = 2
    handler._span_emitter.emit_continuous_flow_batch = lambda event, fp, flow_name, update_id: emitted.append(
        (event, fp, flow_name, update_id)
    )

    for idx in range(5):
        event = _flow_progress_event("flow-a", "COMPLETED", f"2024-01-15T10:00:0{idx}Z", update_id="upd-1")
        event["details"]["flow_progress"]["metrics"]["large"] = "x" * 1000
        handler._try_emit_continuous_batch("upd-1", [event])

    dedupe_keys = list(handler._buffer.emitted_flow_batches["upd-1"])
    assert len(emitted) == 5
    assert len(dedupe_keys) == 2
    assert all(len(key) < 200 for key in dedupe_keys)
    assert all("large" not in key for key in dedupe_keys)


def test_pending_buffer_snapshot_clears_continuous_flow_dedupe_state():
    buffer = _SdpPendingBuffer(
        max_events_per_update=10,
        terminal_flush_delay_s=0.0,
        continuous_mode=True,
    )
    buffer.pending_updates["upd-1"] = deque([_create_update_event(update_id="upd-1")])
    assert buffer.mark_flow_batch_emitted("upd-1", "batch-1") is True

    snapshot = buffer.snapshot_all_and_clear()

    assert list(snapshot) == ["upd-1"]
    assert buffer.emitted_flow_batches == {}


def test_force_flush_flushes_available_providers_and_ignores_failures():
    calls = []

    class _Provider:
        def __init__(self, name, fail=False):
            self.name = name
            self.fail = fail

        def force_flush(self, timeout_millis):
            calls.append((self.name, timeout_millis))
            if self.fail:
                raise RuntimeError("closed")

    handler = SdpEventHandler(
        tracer=None,
        meter=None,
        tracer_provider=_Provider("traces"),
        meter_provider=_Provider("metrics", fail=True),
        logger_provider=_Provider("logs"),
    )

    handler._force_flush()

    assert calls == [("traces", 10000), ("metrics", 10000), ("logs", 10000)]


def test_register_hook_invokes_active_handler(monkeypatch):
    calls = []
    registered = []
    kwargs = {"x": "y"}
    event = {"event": 1}
    module_name = "pyspark.pipelines"
    hook_mod = ModuleType(module_name)

    def on_event_hook(**kwargs):
        def _decorator(fn):
            registered.append((kwargs, fn))
            return fn

        return _decorator

    hook_mod.on_event_hook = on_event_hook
    if "." in module_name:
        monkeypatch.setitem(sys.modules, module_name.split(".", 1)[0], ModuleType(module_name.split(".", 1)[0]))
    monkeypatch.setitem(sys.modules, module_name, hook_mod)
    monkeypatch.setattr(
        sdp_lifecycle_mod,
        "_active_handler",
        SimpleNamespace(handle_event=lambda event: calls.append(event)),
    )

    assert sdp_lifecycle_mod._register_pipelines_hook(kwargs) is True
    registered[0][1](event)

    assert registered[0][0] == kwargs
    assert calls == [event]


def test_register_hook_helper_returns_false_when_module_is_unavailable(monkeypatch):
    monkeypatch.delitem(sys.modules, "pyspark.pipelines", raising=False)

    assert sdp_lifecycle_mod._register_pipelines_hook({}) is False


class TestHandleEvent:
    def test_groups_by_update_id(self, otel_env):
        handler, _ = _make_handler(otel_env)
        handler.handle_event(
            _make_event("user_action", "2024-01-15T10:00:00Z", update_id="upd-1"))
        handler.handle_event(
            _make_event("flow_progress", "2024-01-15T10:00:01Z", update_id="upd-2"))
        handler.handle_event(
            _make_event("update_progress", "2024-01-15T10:00:02Z", update_id="upd-1"))
        assert len(handler._buffer.pending_updates) == 2
        assert len(handler._buffer.pending_updates["upd-1"]) == 2
        assert len(handler._buffer.pending_updates["upd-2"]) == 1

    def test_skips_events_without_update_id(self, otel_env):
        handler, _ = _make_handler(otel_env)
        handler.handle_event({"event_type": "system", "origin": {}, "timestamp": "t"})
        assert len(handler._buffer.pending_updates) == 0

    def test_auto_emits_on_terminal(self, otel_env):
        handler, _ = _make_handler(otel_env, terminal_flush_delay_s=0.01)
        for event in _minimal_update_events():
            handler.handle_event(event)

        time.sleep(0.05)
        assert "upd-1" not in handler._buffer.pending_updates
        spans = otel_env.get_finished_spans()
        assert len(spans) > 0

    def test_terminal_update_waits_for_late_flow_metrics(self, otel_env):
        handler, _ = _make_handler(
            otel_env,
            terminal_flush_delay_s=60.0,
            runtime_ctx={"sdp.execution.mode": "CONTINUOUS"},
        )

        early_events = [
            _create_update_event(ts="2024-01-15T10:00:00.000Z"),
            _update_progress_event("RUNNING", "2024-01-15T10:00:01.000Z"),
            _flow_progress_event(
                "catalog.schema.users",
                "STARTING",
                "2024-01-15T10:00:02.000Z",
            ),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:05.000Z"),
        ]
        for event in early_events:
            handler.handle_event(event)

        assert len(otel_env.get_finished_spans()) == 0

        handler.handle_event(
            _flow_progress_event(
                "catalog.schema.users",
                "RUNNING",
                "2024-01-15T10:00:05.002Z",
                num_output_rows=300,
            )
        )
        handler.flush()

        root = _span_named(otel_env, "sdp.pipeline.update")
        flow = _span_named(otel_env, "sdp.flow.catalog.schema.users")
        assert root.end_time == _iso_to_ns("2024-01-15T10:00:05.002Z")
        assert flow.end_time == _iso_to_ns("2024-01-15T10:00:05.002Z")
        assert flow.attributes["sdp.flow.output_rows"] == 300


class TestNonTerminalBuffering:
    def test_does_not_emit_non_terminal(self, otel_env):
        handler, _ = _make_handler(otel_env)
        handler.handle_event(_create_update_event())
        handler.handle_event(
            _update_progress_event("RUNNING", "2024-01-15T10:00:01.000Z"))
        assert "upd-1" in handler._buffer.pending_updates
        assert len(otel_env.get_finished_spans()) == 0

    def test_pending_updates_buffer_is_bounded(self, otel_env):
        handler, _ = _make_handler(otel_env)
        handler._max_events_per_update = 1000
        handler._buffer.pending_updates["upd-1"] = deque(maxlen=3)
        for idx in range(5):
            handler.handle_event(
                _make_event("user_action", f"2024-01-15T10:00:0{idx}Z", update_id="upd-1")
            )
        assert len(handler._buffer.pending_updates["upd-1"]) == 3
        assert handler._buffer.dropped_pending_events["upd-1"] == 2

    def test_pending_buffer_preserves_initial_starting_event_when_bounded(self, otel_env):
        handler, _ = _make_handler(otel_env)
        handler._buffer.pending_updates["upd-1"] = deque(maxlen=3)

        handler.handle_event(_flow_progress_event("flow-a", "STARTING", "2024-01-15T10:00:00Z"))
        handler.handle_event(_make_event("user_action", "2024-01-15T10:00:01Z", update_id="upd-1"))
        handler.handle_event(_flow_progress_event("flow-a", "RUNNING", "2024-01-15T10:00:02Z"))
        handler.handle_event(_flow_progress_event("flow-a", "COMPLETED", "2024-01-15T10:00:03Z"))

        events = list(handler._buffer.pending_updates["upd-1"])
        assert events[0]["details"]["flow_progress"]["status"] == "STARTING"
        assert [event["timestamp"] for event in events] == [
            "2024-01-15T10:00:00Z",
            "2024-01-15T10:00:02Z",
            "2024-01-15T10:00:03Z",
        ]
        assert handler._buffer.dropped_pending_events["upd-1"] == 1


class TestUpdateSpans:
    def test_continuous_flow_batch_uses_prior_batch_end_and_records_zero_rows(self):
        class _Span:
            def __init__(self, name, attributes, start_time):
                self.name = name
                self.attributes = attributes
                self.start_time = start_time
                self.end_time = None

            def set_status(self, *_args):
                pass

            def end(self, *, end_time=None):
                self.end_time = end_time

        class _Tracer:
            def __init__(self):
                self.spans = []

            def start_span(self, name, *, attributes, start_time):
                span = _Span(name, attributes, start_time)
                self.spans.append(span)
                return span

        class _Metrics:
            def __init__(self):
                self.rows = []

            def record_single_flow_batch(self, *args):
                self.rows.append(args)

        tracer = _Tracer()
        metrics = _Metrics()
        emitter = _SdpSpanEmitter(tracer, metrics, {})

        emitter.emit_continuous_flow_batch(
            {"timestamp": "2024-01-15T10:00:01.000Z"},
            {"metrics": {"num_output_rows": 0}},
            "flow-a",
            "upd-1",
        )
        emitter.emit_continuous_flow_batch(
            {"timestamp": "2024-01-15T10:00:03.000Z"},
            {"metrics": {"num_output_rows": 3}},
            "flow-a",
            "upd-1",
        )

        assert metrics.rows == [("flow-a", 0), ("flow-a", 3)]
        assert [span.start_time for span in tracer.spans] == [
            _iso_to_ns("2024-01-15T10:00:01.000Z"),
        ]
        assert [span.end_time for span in tracer.spans] == [
            _iso_to_ns("2024-01-15T10:00:03.000Z"),
        ]
        assert [span.attributes["sdp.flow.output_rows"] for span in tracer.spans] == [3]

    def test_update_span_is_ended_when_status_setting_fails(self):
        class _Span:
            ended = False

            def set_status(self, *_args, **_kwargs):
                raise RuntimeError("status failed")

            def end(self, **_kwargs):
                self.ended = True

        class _Tracer:
            def __init__(self):
                self.span = _Span()

            def start_span(self, *_args, **_kwargs):
                return self.span

        class _Metrics:
            def record_update_duration(self, *_args, **_kwargs):
                pass

        tracer = _Tracer()
        emitter = _SdpSpanEmitter(tracer, _Metrics(), {})

        with pytest.raises(RuntimeError, match="status failed"):
            emitter.emit_update(
                _SdpUpdateSummary(
                    update_id="upd-1",
                    terminal_state="COMPLETED",
                    terminal_ts="2024-01-15T10:00:05Z",
                ),
                [],
                [],
            )

        assert tracer.span.ended is True

    def test_flow_span_is_ended_when_event_assembly_fails(self):
        class _Span:
            ended = False

            def set_status(self, *_args, **_kwargs):
                pass

            def add_event(self, *_args, **_kwargs):
                raise RuntimeError("event failed")

            def end(self, **_kwargs):
                self.ended = True

        class _Tracer:
            def __init__(self):
                self.span = _Span()

            def start_span(self, *_args, **_kwargs):
                return self.span

        class _Metrics:
            def record_flow_metrics(self, *_args, **_kwargs):
                pass

        tracer = _Tracer()
        emitter = _SdpSpanEmitter(tracer, _Metrics(), {})
        summary = _SdpFlowSummary(
            name="flow-a",
            status="RUNNING",
            progress_checkpoints=(
                _SdpProgressCheckpoint(
                    timestamp="2024-01-15T10:00:02Z",
                    metrics={"num_output_rows": 1},
                ),
            ),
        )

        with pytest.raises(RuntimeError, match="event failed"):
            emitter.emit_flow_span(summary, None)

        assert tracer.span.ended is True

    def test_root_span_attributes_and_timing(self, otel_env):
        handler, _ = _make_handler(otel_env)
        events = [
            _create_update_event(
                ts="2024-01-15T10:00:00.000Z",
                full_refresh=True, cause="JOB_TASK",
            ),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:05.000Z"),
        ]
        handler._emit_update_trace("upd-1", events)

        root = [span for span in otel_env.get_finished_spans() if span.name == "sdp.pipeline.update"]
        assert len(root) == 1
        attrs = dict(root[0].attributes)
        assert attrs["sdp.pipeline.id"] == "pipe-abc"
        assert attrs["sdp.update.id"] == "upd-1"
        assert attrs["sdp.update.type"] == "FULL_REFRESH"
        assert attrs["sdp.trigger.type"] == "JOB_TASK"
        assert attrs["sdp.update.result"] == "COMPLETED"
        assert attrs["sdp.pipeline.name"] == "test_pipeline"
        assert root[0].start_time == _iso_to_ns("2024-01-15T10:00:00.000Z")
        assert root[0].end_time == _iso_to_ns("2024-01-15T10:00:05.000Z")

    def test_flow_span_attributes_timing_and_parent(self, otel_env):
        handler, _ = _make_handler(otel_env)
        handler._emit_update_trace("upd-1", _minimal_update_events())

        root = _span_named(otel_env, "sdp.pipeline.update")
        flow_spans = _flow_spans(otel_env)
        assert len(flow_spans) == 1
        flow = flow_spans[0]
        attrs = dict(flow.attributes)
        assert attrs["sdp.flow.name"] == "catalog.schema.users"
        assert attrs["sdp.flow.output_rows"] == 124509
        assert attrs["sdp.flow.backlog_bytes"] == 0
        assert attrs["sdp.flow.status"] == "COMPLETED"
        assert attrs["sdp.flow.id"] == "flow-abc"
        assert attrs["sdp.source_code.path"] == "/path/to/notebook.py"
        assert attrs["sdp.source_code.line"] == 8
        assert attrs["sdp.data_quality.dropped_records"] == 0
        assert attrs["sdp.data_quality.warned_records"] == 0
        assert flow.start_time == _iso_to_ns("2024-01-15T10:00:02.000Z")
        assert flow.end_time == _iso_to_ns("2024-01-15T10:00:04.300Z")
        assert flow.parent.trace_id == root.context.trace_id
        assert flow.parent.span_id == root.context.span_id

    def test_flow_output_rows_sum_across_productive_events(self, otel_env):
        handler, _ = _make_handler(otel_env)
        events = [
            _create_update_event(ts="2024-01-15T10:00:00.000Z"),
            _flow_progress_event(
                "catalog.schema.users",
                "STARTING",
                "2024-01-15T10:00:01.000Z",
            ),
            _flow_progress_event(
                "catalog.schema.users",
                "RUNNING",
                "2024-01-15T10:00:02.000Z",
                num_output_rows=100,
            ),
            _flow_progress_event(
                "catalog.schema.users",
                "RUNNING",
                "2024-01-15T10:00:03.000Z",
                num_output_rows=200,
            ),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:04.000Z"),
        ]

        handler._emit_update_trace("upd-1", events)

        flow = _span_named(otel_env, "sdp.flow.catalog.schema.users")
        assert flow.attributes["sdp.flow.output_rows"] == 300
        assert flow.end_time == _iso_to_ns("2024-01-15T10:00:03.000Z")


class TestProgressCheckpoints:
    def test_running_metrics_become_span_events(self, otel_env):
        handler, _ = _make_handler(otel_env)
        events = [
            _create_update_event(ts="2024-01-15T10:00:00.000Z"),
            _flow_progress_event(
                "catalog.schema.big_table", "STARTING",
                "2024-01-15T10:00:01.000Z",
            ),
            _flow_progress_event(
                "catalog.schema.big_table", "RUNNING",
                "2024-01-15T10:00:10.000Z",
                num_output_rows=50000,
            ),
            _flow_progress_event(
                "catalog.schema.big_table", "RUNNING",
                "2024-01-15T10:00:20.000Z",
                num_output_rows=150000, backlog_bytes=1024,
            ),
            _flow_progress_event(
                "catalog.schema.big_table", "COMPLETED",
                "2024-01-15T10:00:30.000Z",
                num_output_rows=200000,
            ),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:31.000Z"),
        ]
        handler._emit_update_trace("upd-1", events)

        flow = _span_named(otel_env, "sdp.flow.catalog.schema.big_table")
        progress_events = [ev for ev in flow.events if ev.name == "sdp.flow.progress"]
        assert len(progress_events) == 2  # two RUNNING events with metrics
        assert progress_events[0].attributes["sdp.flow.output_rows"] == 50000
        assert progress_events[1].attributes["sdp.flow.output_rows"] == 150000
        assert progress_events[1].attributes["sdp.flow.backlog_bytes"] == 1024
        # Timestamps should be set
        assert progress_events[0].timestamp == _iso_to_ns("2024-01-15T10:00:10.000Z")
        assert progress_events[1].timestamp == _iso_to_ns("2024-01-15T10:00:20.000Z")

    def test_running_without_metrics_no_span_event(self, otel_env):
        handler, _ = _make_handler(otel_env)
        events = [
            _create_update_event(ts="2024-01-15T10:00:00.000Z"),
            _flow_progress_event(
                "catalog.schema.t", "STARTING", "2024-01-15T10:00:01.000Z",
            ),
            # RUNNING with no metrics (num_output_rows=0 is default, not set)
            _make_event("flow_progress", "2024-01-15T10:00:02.000Z", "upd-1",
                        details={"flow_progress": {"status": "RUNNING", "metrics": {}}},
                        origin_extra={"flow_name": "catalog.schema.t"}),
            _flow_progress_event(
                "catalog.schema.t", "COMPLETED", "2024-01-15T10:00:05.000Z",
            ),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:06.000Z"),
        ]
        handler._emit_update_trace("upd-1", events)

        flow = _span_named(otel_env, "sdp.flow.catalog.schema.t")
        progress_events = [ev for ev in flow.events if ev.name == "sdp.flow.progress"]
        assert len(progress_events) == 0


class TestLiveProgressGauge:
    def test_live_gauge_updates_on_running(self, otel_env):
        handler, reader = _make_handler(otel_env)
        # Feed RUNNING events one at a time (simulating real-time)
        handler.handle_event(_create_update_event())
        handler.handle_event(_flow_progress_event(
            "catalog.schema.t", "STARTING", "2024-01-15T10:00:01.000Z"))
        handler.handle_event(_flow_progress_event(
            "catalog.schema.t", "RUNNING", "2024-01-15T10:00:10.000Z",
            num_output_rows=5000))
        handler.handle_event(_flow_progress_event(
            "catalog.schema.t", "RUNNING", "2024-01-15T10:00:20.000Z",
            num_output_rows=15000))

        # Update NOT yet complete — spans not emitted
        assert len(otel_env.get_finished_spans()) == 0
        # But gauge metric should already have been recorded
        assert "sdp.flow.in_progress_rows" in _metric_names(reader)


class TestMetricsRecorded:
    def test_metrics(self, otel_env):
        handler, reader = _make_handler(otel_env)
        handler._emit_update_trace("upd-1", _minimal_update_events())

        metric_names = _metric_names(reader)

        assert "sdp.flow.output_rows" in metric_names
        assert "sdp.flow.duration_ms" in metric_names
        assert "sdp.pipeline.update_duration_ms" in metric_names
        assert "sdp.flow.duration" not in metric_names
        assert "sdp.pipeline.update.duration" not in metric_names

    def test_zero_output_rows_are_recorded_when_reported(self):
        class _Counter:
            def __init__(self):
                self.calls = []

            def add(self, value, attrs):
                self.calls.append((value, attrs))

        counter = _Counter()
        recorder = _SdpMetricRecorder(None)
        recorder._output_rows = counter

        recorder.record_single_flow_batch("flow-a", 0)
        recorder.record_single_flow_batch("flow-a", None)

        assert counter.calls == [(0, {"sdp.flow.name": "flow-a"})]

    def test_flow_duration_skips_negative_intervals_but_records_zero_rows(self):
        class _Counter:
            def __init__(self):
                self.calls = []

            def add(self, value, attrs):
                self.calls.append((value, attrs))

        class _Histogram:
            def __init__(self):
                self.calls = []

            def record(self, value, attrs):
                self.calls.append((value, attrs))

        output_rows = _Counter()
        flow_duration = _Histogram()
        recorder = _SdpMetricRecorder(None)
        recorder._output_rows = output_rows
        recorder._flow_duration = flow_duration

        recorder.record_flow_metrics(
            "flow-a",
            output_rows=0,
            start_ns=10,
            end_ns=5,
            backlog_bytes=0,
            dq_dropped=0,
            dq_warned=0,
        )

        assert output_rows.calls == [(0, {"sdp.flow.name": "flow-a"})]
        assert flow_duration.calls == []


class TestErrorEvents:
    def test_failed_update(self, otel_env):
        handler, _ = _make_handler(otel_env)
        events = [
            _create_update_event(ts="2024-01-15T10:00:00.000Z"),
            _update_progress_event("RUNNING", "2024-01-15T10:00:01.000Z"),
            _make_event(
                "update_progress", "2024-01-15T10:00:03.000Z", "upd-1",
                level="ERROR", message="Pipeline failed",
                error={"message": "OutOfMemoryError"},
            ),
            _update_progress_event("FAILED", "2024-01-15T10:00:03.000Z"),
        ]
        handler._emit_update_trace("upd-1", events)

        root = _span_named(otel_env, "sdp.pipeline.update")
        assert root.status.status_code == StatusCode.ERROR
        error_events = [ev for ev in root.events if ev.name == "sdp.error"]
        assert len(error_events) == 1
        assert error_events[0].attributes["sdp.event.message"] == "OutOfMemoryError"

    def test_dq_violations_on_flow_attrs(self, otel_env):
        handler, _ = _make_handler(otel_env)
        events = [
            _create_update_event(ts="2024-01-15T10:00:00.000Z"),
            _flow_progress_event(
                "catalog.schema.users", "STARTING",
                "2024-01-15T10:00:02.000Z",
            ),
            _flow_progress_event(
                "catalog.schema.users", "COMPLETED",
                "2024-01-15T10:00:04.000Z",
                num_output_rows=100, dq_dropped=5, dq_warned=3,
            ),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:05.000Z"),
        ]
        handler._emit_update_trace("upd-1", events)

        flow = _flow_spans(otel_env)[0]
        assert flow.attributes["sdp.data_quality.dropped_records"] == 5
        assert flow.attributes["sdp.data_quality.warned_records"] == 3


class TestFlush:
    def test_flush_emits_pending(self, otel_env):
        handler, _ = _make_handler(otel_env)
        # Buffer events but don't reach terminal state
        handler.handle_event(_create_update_event())
        handler.handle_event(
            _update_progress_event("RUNNING", "2024-01-15T10:00:01.000Z"))
        assert "upd-1" in handler._buffer.pending_updates
        assert len(otel_env.get_finished_spans()) == 0

        handler.flush()
        assert len(handler._buffer.pending_updates) == 0
        assert len(otel_env.get_finished_spans()) > 0


class TestSdpConfigResolution:
    def _resolved_no_auth(self):
        return {
            "mode": "none",
            "headers": {},
            "auth_provider": None,
            "client_id": "",
            "client_secret": "",
            "token": "",
            "token_url": "",
            "scopes": "",
            "basic_username": "",
            "basic_password": "",
        }

    def _spark_conf(self, values=None):
        return patch(
            "pyspark_otel.sdp.config._get_spark_session",
            return_value=FakeSparkSession(values),
        )

    def _resolve(self, **overrides):
        kwargs = {
            "endpoint": "https://collector.example.com",
            "service_name": "",
            "traces_table": "",
            "metrics_table": "",
            "logs_table": "",
            "auth_headers": None,
            "config": None,
        }
        kwargs.update(overrides)
        return _resolve_sdp_config(**kwargs)

    def _resolve_no_auth(self, **overrides):
        with patch("pyspark_otel.sdp.config._resolve_sdp_auth", return_value=self._resolved_no_auth()):
            return self._resolve(**overrides)

    def test_rejects_config_mixed_with_keyword_tables_headers_or_exporters(self):
        cfg = OtelConfig(
            endpoint="https://explicit.example/api/2.0/otel",
            service_name="explicit-sdp",
            headers={"x-explicit": "1"},
            tables=DatabricksTables(
                traces="explicit.obs.traces",
                logs="explicit.obs.logs",
                metrics="explicit.obs.metrics",
            ),
        )
        with (
            self._spark_conf(),
            pytest.raises(ValueError, match="config= cannot be combined"),
        ):
            self._resolve_no_auth(
                traces_table="unexpected.obs.traces",
                auth_headers={"x-keyword": "1"},
                config=cfg,
            )

    def test_resolves_config_and_runtime_extra_exporters(self):
        cfg = OtelConfig(
            endpoint="https://collector.example/api/2.0/otel",
            extra_exporters=(
                {
                    "endpoint": "https://fanout-config.example/otel",
                    "headers": {"x-fanout": "config"},
                    "signals": ["traces", "metrics"],
                },
            ),
        )

        with (
            self._spark_conf(
                {
                    "spark.otel.exporter.otlp.fanout.endpoint": "https://fanout-conf.example/otel",
                    "spark.otel.exporter.otlp.fanout.signals": "logs",
                }
            ),
        ):
            resolved = self._resolve_no_auth(config=cfg)

        assert [destination.endpoint for destination in resolved.extra_exporters] == [
            "https://fanout-config.example/otel",
            "https://fanout-conf.example/otel",
        ]
        assert resolved.extra_exporters[0].signals == ("traces", "metrics")
        assert resolved.extra_exporters[1].signals == ("logs",)

    def test_keyword_args_override_conf_and_env_without_config(self):
        with (
            self._spark_conf(
                {
                    "spark.otel.exporter.otlp.endpoint": "https://conf.example/api/2.0/otel",
                    "spark.otel.service.name": "conf-service",
                    "spark.databricks.workspaceUrl": "conf-workspace.cloud.databricks.com",
                }
            ),
            patch.dict(
                "os.environ",
                {"OTEL_EXPORTER_OTLP_ENDPOINT": "https://env.example/api/2.0/otel"},
                clear=False,
            ),
        ):
            resolved = self._resolve_no_auth(
                endpoint="https://keyword.example/api/2.0/otel",
                service_name="keyword-service",
                traces_table="keyword.obs.traces",
                metrics_table="keyword.obs.metrics",
                logs_table="keyword.obs.logs",
                auth_headers=None,
                config=None,
            )
        assert resolved.endpoint == "https://keyword.example/api/2.0/otel"
        assert resolved.service_name == "keyword-service"
        assert resolved.tables.traces == "keyword.obs.traces"

    def test_autodetect_endpoint_from_workspace_when_unset(self):
        with (
            self._spark_conf({"spark.databricks.workspaceUrl": "my-workspace.cloud.databricks.com"}),
            patch.dict("os.environ", {}, clear=True),
        ):
            resolved = self._resolve_no_auth(
                endpoint="",
                service_name="",
            )
        assert resolved.endpoint == "https://my-workspace.cloud.databricks.com/api/2.0/otel"

    def test_autodetect_endpoint_from_selected_profile_when_unset(self):
        with (
            self._spark_conf(),
            patch(
                "pyspark_otel.runtime_config.databricks_sdk_host",
                return_value="https://profile-workspace.cloud.databricks.com",
            ),
        ):
            resolved = self._resolve_no_auth(
                endpoint="",
                config=OtelConfig(profile="DEFAULT"),
            )

        assert resolved.profile == "DEFAULT"
        assert resolved.hostname == "https://profile-workspace.cloud.databricks.com"
        assert resolved.endpoint == "https://profile-workspace.cloud.databricks.com/api/2.0/otel"

    @pytest.mark.parametrize(
        ("config", "expected_mode", "expected_auth", "expected_header"),
        [
            (
                OtelConfig(auth=OtelAuthConfig(mode="bearer", token="abc123", headers={"x-auth-scope": "sdp"})),
                "bearer",
                "Bearer abc123",
                ("x-auth-scope", "sdp"),
            ),
            (
                OtelConfig(auth=OtelAuthConfig(mode="basic", basic_username="alice", basic_password="secret")),
                "basic",
                "Basic ",
                None,
            ),
            (
                OtelConfig(auth=OtelAuthConfig(mode="oauth", client_id="cid", client_secret="csec")),
                "oauth",
                "Bearer oauth-token",
                None,
            ),
        ],
    )
    def test_resolves_explicit_auth_modes(self, config, expected_mode, expected_auth, expected_header):
        with (
            self._spark_conf(),
            patch("pyspark_otel.sdp.config.acquire_oauth_token", return_value="oauth-token") as mock_oauth,
        ):
            resolved = self._resolve(config=config)
        assert resolved.auth.mode == expected_mode
        assert resolved.headers["Authorization"].startswith(expected_auth)
        if expected_header:
            assert resolved.headers[expected_header[0]] == expected_header[1]
        assert mock_oauth.call_count == (1 if expected_mode == "oauth" else 0)

    @pytest.mark.parametrize(
        ("auth_config", "expected_headers"),
        [
            (OtelAuthConfig(mode="auto"), {"Authorization": "Bearer notebook-token"}),
            (OtelAuthConfig(mode="none"), {}),
            (OtelAuthConfig(mode="custom", headers={"x-custom": "1"}), {"x-custom": "1"}),
        ],
    )
    def test_notebook_token_policy_by_auth_mode(self, auth_config, expected_headers):
        with (
            self._spark_conf(),
            patch("pyspark_otel.sdp.config.sdk_auth_headers", return_value={}),
            patch("pyspark_otel.sdp.config.detect_runtime_bearer_token", return_value="notebook-token"),
        ):
            resolved = self._resolve(
                endpoint="https://workspace.example.com/api/2.0/otel",
                config=OtelConfig(auth=auth_config),
            )
        assert resolved.headers == expected_headers

    @pytest.mark.parametrize("profile", ["", "DEFAULT"])
    def test_resolves_native_auth_with_endpoint_scoped_sdk_headers(self, profile):
        cfg = OtelConfig(profile=profile, auth=OtelAuthConfig(mode="native"))
        with (
            self._spark_conf(),
            patch(
                "pyspark_otel.sdp.config.sdk_auth_headers",
                return_value={"Authorization": "Bearer native-token"},
            ) as mock_sdk_auth,
        ):
            resolved = self._resolve(
                endpoint="https://workspace.example.com/api/2.0/otel",
                config=cfg,
            )

        mock_sdk_auth.assert_called_once_with("https://workspace.example.com/api/2.0/otel", profile=profile)
        assert resolved.auth.mode == "native"
        assert resolved.headers["Authorization"] == "Bearer native-token"


class TestRefreshingExporter:
    def test_rebuilds_delegate_when_refreshed_headers_change(self):
        header_values = iter(
            [
                {"Authorization": "Bearer first", "X-Request": "1"},
                {"Authorization": "Bearer second", "X-Request": "2"},
            ]
        )

        class _FakeDelegate:
            def __init__(self, headers):
                self.headers = dict(headers)
                self.calls = []
                self.shutdown_calls = 0

            def export(self, items, *args, **kwargs):
                self.calls.append(
                    {
                        "headers": dict(self.headers),
                        "items": list(items),
                    }
                )
                return "ok"

            def shutdown(self, *args, **kwargs):
                self.shutdown_calls += 1
                return True

            def force_flush(self, *args, **kwargs):
                return True

        delegates = []

        def exporter_factory(headers):
            delegate = _FakeDelegate(headers)
            delegates.append(delegate)
            return delegate

        exporter = sdp_sdk_mod._RefreshingExporter(
            exporter_factory,
            SimpleNamespace(headers=lambda: next(header_values)),
            {"Content-Type": "application/x-protobuf"},
            signal="traces",
        )

        assert exporter.export(["first"]) == "ok"
        assert delegates[0].calls[0]["headers"]["Authorization"] == "Bearer first"

        assert exporter.export(["second"]) == "ok"
        assert delegates[1].calls[0]["headers"]["Authorization"] == "Bearer second"
        assert delegates[0].shutdown_calls == 1

    def test_shutdown_and_force_flush_proxy_to_delegate(self):
        shutdown_calls = []
        flush_calls = []
        delegate = SimpleNamespace(
            export=lambda items, *args, **kwargs: True,
            shutdown=lambda *args, **kwargs: shutdown_calls.append((args, kwargs)) or True,
            force_flush=lambda *args, **kwargs: flush_calls.append((args, kwargs)) or True,
        )
        exporter = sdp_sdk_mod._RefreshingExporter(
            lambda _headers: delegate,
            SimpleNamespace(headers=lambda: {}),
            {},
            signal="traces",
        )

        assert exporter.export(["span"]) is True
        assert exporter.force_flush() is True
        assert exporter.shutdown(timeout_millis=1234) is True
        assert exporter.force_flush() is True
        assert shutdown_calls == [((), {"timeout_millis": 1234})]
        assert flush_calls == [((), {"timeout_millis": 30000})]

    def test_export_does_not_mask_delegate_typeerror(self):
        calls = []

        def _export(items, timeout_millis=None):
            calls.append((list(items), timeout_millis))
            raise TypeError("delegate bug")

        delegate = SimpleNamespace(export=_export)
        exporter = sdp_sdk_mod._RefreshingExporter(
            lambda _headers: delegate,
            SimpleNamespace(headers=lambda: {}),
            {},
            signal="metrics",
        )

        with pytest.raises(TypeError, match="delegate bug"):
            exporter.export(["metric"], timeout_millis=2500)

        assert calls == [(["metric"], 2500)]


@pytest.fixture
def sdp_lifecycle_patches(monkeypatch):
    patches = SimpleNamespace(
        auto_validate=MagicMock(return_value=None),
        atexit_register=MagicMock(),
        configure=MagicMock(return_value=(None, None, None, None, None, None)),
        register_hook=MagicMock(return_value=True),
    )
    monkeypatch.setattr("pyspark_otel.config.OtelHandle._auto_validate", patches.auto_validate)
    monkeypatch.setattr(sdp_lifecycle_mod.atexit, "register", patches.atexit_register)
    monkeypatch.setattr(sdp_lifecycle_mod, "_configure_sdp_sdk", patches.configure)
    monkeypatch.setattr(sdp_lifecycle_mod, "_register_pipelines_hook", patches.register_hook)
    sdp_lifecycle_mod._active_handler = None
    sdp_lifecycle_mod._hook_registered = False
    sdp_lifecycle_mod._atexit_registered = False
    return patches


class TestInstrumentSdp:
    @patch("pyspark_otel.sdp.lifecycle._register_pipelines_hook", return_value=True)
    def test_registers_hook(self, mock_register, otel_env):
        handle = instrument_sdp(service_name="test")
        assert handle is not None
        assert sdp_lifecycle_mod._active_handler is not None
        mock_register.assert_called_once()

    def test_registers_atexit_once(self, sdp_lifecycle_patches, otel_env):
        instrument_sdp(service_name="test", instrument_streaming=False, heartbeat_interval_s=0)
        instrument_sdp(service_name="test-2", instrument_streaming=False, heartbeat_interval_s=0)

        stop_calls = [call for call in sdp_lifecycle_patches.atexit_register.call_args_list if call.args == (stop_sdp,)]
        assert len(stop_calls) == 1
        sdp_lifecycle_patches.auto_validate.assert_not_called()

    def test_validation_failure_rolls_back_handler_state(self, sdp_lifecycle_patches, otel_env):
        sdp_lifecycle_patches.auto_validate.side_effect = RuntimeError("bad validation")

        with pytest.raises(RuntimeError, match="bad validation"):
            instrument_sdp(service_name="test", instrument_streaming=False, heartbeat_interval_s=0, validation="raise")

        assert sdp_lifecycle_mod._active_handler is None
        assert all(call.args != (stop_sdp,) for call in sdp_lifecycle_patches.atexit_register.call_args_list)

    def test_config_preserves_explicit_tables_and_handle_uses_resolved_config(
        self,
        sdp_fake_spark,
        sdp_lifecycle_patches,
        otel_env,
    ):
        sdp_fake_spark()

        cfg = OtelConfig(
            endpoint="grpc://10.0.0.2:4317",
            protocol="grpc",
            service_name="config-service",
            headers={"x-custom-header": "present"},
            tables=DatabricksTables(
                traces="catalog.schema.traces",
                logs="catalog.schema.logs",
                metrics="catalog.schema.metrics",
            ),
            auth=OtelAuthConfig(
                mode="bearer",
                token="abc123",
                headers={"x-auth-scope": "sdp"},
            ),
        )

        captured = {}

        def fake_configure_sdp_sdk(**kwargs):
            captured.update(kwargs)
            return None, None, None, None, None, None

        sdp_lifecycle_patches.configure.side_effect = fake_configure_sdp_sdk

        handle = instrument_sdp(
            config=cfg,
            traces_table="",
            metrics_table="",
            logs_table="",
            instrument_streaming=False,
        )

        assert captured["traces_table"] == cfg.tables.traces
        assert captured["metrics_table"] == cfg.tables.metrics
        assert captured["logs_table"] == cfg.tables.logs
        assert captured["protocol"] == "grpc"
        assert captured["auth_headers"]["Authorization"] == "Bearer abc123"
        assert captured["auth_headers"]["x-custom-header"] == "present"
        assert captured["auth_provider"].headers()["Authorization"] == "Bearer abc123"
        assert handle.config.endpoint == cfg.endpoint
        assert handle.config.protocol == "grpc"
        assert handle.config.service_name == cfg.service_name
        assert handle.config.tables == cfg.tables
        assert handle.config.auth.mode == "bearer"
        assert handle.config.auth.token == "abc123"
        assert handle.config.headers["Authorization"] == "Bearer abc123"
        assert handle.config.headers["x-custom-header"] == "present"

        stop_sdp()

    @patch("pyspark_otel.sdp.lifecycle._register_pipelines_hook", return_value=False)
    def test_returns_handler_when_pipelines_hook_unavailable(self, mock_register, otel_env):
        handler = instrument_sdp(service_name="test")
        assert handler is not None

    def test_stop_sdp_flushes(self, otel_env):
        handler, _ = _make_handler(otel_env)
        sdp_lifecycle_mod._active_handler = handler
        handler.handle_event(_create_update_event())
        stop_sdp()
        assert sdp_lifecycle_mod._active_handler is None
        assert len(otel_env.get_finished_spans()) > 0

    @patch("pyspark_otel.sdp.lifecycle._shutdown_sdp_providers_locked")
    @patch("pyspark_otel.sdp.lifecycle._uninstrument_sdp_streaming")
    @patch("pyspark_otel.sdp.lifecycle._stop_heartbeat")
    def test_stop_sdp_clears_handler_state_when_flush_raises(
        self,
        mock_stop_heartbeat,
        mock_uninstrument,
        mock_shutdown,
    ):
        handler = MagicMock()
        handler.flush.side_effect = RuntimeError("flush failed")
        sdp_lifecycle_mod._active_handler = handler

        stop_sdp()

        mock_stop_heartbeat.assert_called_once_with()
        mock_uninstrument.assert_called_once_with()
        mock_shutdown.assert_called_once_with()
        assert sdp_lifecycle_mod._active_handler is None

    def test_stop_heartbeat_clears_global_thread(self):
        thread = MagicMock()
        thread.is_alive.return_value = True
        stop_event = MagicMock()
        sdp_lifecycle_mod._heartbeat_thread = thread
        sdp_lifecycle_mod._heartbeat_stop = stop_event

        sdp_lifecycle_mod._stop_heartbeat(join_timeout_s=0.25)

        stop_event.set.assert_called_once_with()
        thread.join.assert_called_once_with(timeout=0.25)
        assert sdp_lifecycle_mod._heartbeat_thread is None


def _registered_listener(fake_spark):
    return fake_spark.streams.listeners[0]


@pytest.fixture
def sdp_fake_spark(monkeypatch):
    def factory(conf=None):
        fake_spark = FakeSparkSession(conf)
        monkeypatch.setattr(sdp_lifecycle_mod, "_get_spark_session", lambda: fake_spark)
        monkeypatch.setattr(sdp_lifecycle_mod, "_register_pipelines_hook", lambda _kwargs: True)
        streaming_mod._listener = None
        return fake_spark

    return factory


class TestInstrumentSdpStreaming:
    @pytest.mark.parametrize(
        ("instrument_streaming", "expected_listener_count"),
        [
            (True, 1),
            (False, 0),
        ],
    )
    def test_streaming_listener_registration_flag(
        self, sdp_fake_spark, otel_env, instrument_streaming, expected_listener_count
    ):
        fake_spark = sdp_fake_spark()

        instrument_sdp(service_name="test", instrument_streaming=instrument_streaming)

        assert len(fake_spark.streams.listeners) == expected_listener_count
        if expected_listener_count:
            assert isinstance(_registered_listener(fake_spark), streaming_mod._OtelStreamingListener)

    def test_readstream_capture_registered_when_streaming_listener_disabled(self, sdp_fake_spark, otel_env):
        pytest.importorskip("pyspark")
        sdp_fake_spark()
        readstream_mod.uninstrument_readstream_options()

        try:
            instrument_sdp(service_name="test", instrument_streaming=False, heartbeat_interval_s=0)
            assert readstream_mod._state.patched
        finally:
            stop_sdp()
            readstream_mod.uninstrument_readstream_options()

    def test_readstream_capture_patches_sdp_runtime_reader_class(self, sdp_fake_spark, otel_env):
        class RuntimeDataStreamReader:
            def option(self, _key, _value):
                return self

            def table(self, _table_name):
                return SimpleNamespace()

        fake_spark = sdp_fake_spark()
        fake_spark.readStream = RuntimeDataStreamReader()
        readstream_mod.uninstrument_readstream_options()

        try:
            instrument_sdp(service_name="test", instrument_streaming=False, heartbeat_interval_s=0)
            max_files_per_trigger = 7
            df = (
                fake_spark.readStream.option("skipChangeCommits", "true")
                .option("maxFilesPerTrigger", max_files_per_trigger)
                .option("cloudFiles.clientSecret", "secret-value")
                .table("catalog.schema.source_table")
            )

            sources = getattr(df, "_pyspark_otel_readstream_sources", ())
            assert sources
            source = sources[0]
            assert source["table"] == "catalog.schema.source_table"
            assert source["options"]["skipChangeCommits"] == "true"
            assert source["options"]["maxFilesPerTrigger"] == "7"
            assert "cloudFiles.clientSecret" not in source["options"]
        finally:
            stop_sdp()
            readstream_mod.uninstrument_readstream_options()

    def test_streaming_listener_uses_sdp_providers(self, sdp_fake_spark, otel_env):
        fake_spark = sdp_fake_spark()

        instrument_sdp(
            service_name="test",
            endpoint="https://workspace.example.com/api/2.0/otel",
            config=OtelConfig(
                auth=OtelAuthConfig(mode="none"),
                tables=DatabricksTables(traces="cat.schema.traces"),
            ),
        )

        listener = _registered_listener(fake_spark)
        # The tracer should come from SDP's tracer_provider, not global
        assert listener._tracer is not None
        tracer_provider = sdp_lifecycle_mod._active_handler._tracer_provider
        assert tracer_provider is not None

    def test_streaming_listener_emits_logs_on_progress(self, sdp_fake_spark, otel_env):
        fake_spark = sdp_fake_spark()

        instrument_sdp(
            service_name="test",
            logs_table="cat.schema.logs",
        )

        listener = _registered_listener(fake_spark)

        # Emit a progress event through the listener
        progress = SimpleNamespace(
            id="query-1", runId="run-1", name="orders",
            timestamp="2024-01-15T10:00:05Z",
            json='{"id":"query-1","runId":"run-1","batchId":3}',
            batchId=3, batchDuration=1200,
            inputRowsPerSecond=12.5, processedRowsPerSecond=11.0,
            numInputRows=15,
            durationMs={"addBatch": 600},
            eventTime={},
            sources=[], sink=None, stateOperators=[],
        )
        listener.onQueryProgress(SimpleNamespace(progress=progress))

        # The log emitter should have been called without errors
        assert listener._log_emitter is not None

    def test_stop_sdp_removes_streaming_listener(self, sdp_fake_spark, otel_env):
        fake_spark = sdp_fake_spark()

        instrument_sdp(service_name="test")
        assert len(fake_spark.streams.listeners) == 1

        stop_sdp()
        assert len(fake_spark.streams.listeners) == 0

    def test_reinstrument_replaces_streaming_listener(self, sdp_fake_spark, otel_env):
        fake_spark = sdp_fake_spark()

        instrument_sdp(service_name="test")
        first_listener = _registered_listener(fake_spark)

        # Re-instrument should replace, not double-register
        sdp_lifecycle_mod._hook_registered = False  # allow re-registration
        instrument_sdp(service_name="test-2")
        assert len(fake_spark.streams.listeners) == 1
        assert _registered_listener(fake_spark) is not first_listener

    def test_reinstrument_recovers_when_previous_flush_raises(
        self,
        monkeypatch,
        sdp_lifecycle_patches,
        otel_env,
    ):
        mock_stop_heartbeat = MagicMock()
        mock_uninstrument = MagicMock()
        mock_shutdown = MagicMock()
        monkeypatch.setattr(sdp_lifecycle_mod, "_stop_heartbeat", mock_stop_heartbeat)
        monkeypatch.setattr(sdp_lifecycle_mod, "_uninstrument_sdp_streaming", mock_uninstrument)
        monkeypatch.setattr(sdp_lifecycle_mod, "_shutdown_sdp_providers_locked", mock_shutdown)
        previous_handler = MagicMock()
        previous_handler.flush.side_effect = RuntimeError("flush failed")
        sdp_lifecycle_mod._active_handler = previous_handler
        sdp_lifecycle_mod._hook_registered = False

        handle = instrument_sdp(
            service_name="test",
            instrument_streaming=False,
            heartbeat_interval_s=0,
        )

        assert handle is not None
        mock_stop_heartbeat.assert_called_once_with()
        mock_uninstrument.assert_called_once_with()
        mock_shutdown.assert_called_once_with()
        assert sdp_lifecycle_mod._active_handler is not None
        assert sdp_lifecycle_mod._active_handler is not previous_handler

    def test_streaming_emit_flags_propagate(self, sdp_fake_spark, otel_env):
        fake_spark = sdp_fake_spark()

        instrument_sdp(
            service_name="test",
            streaming_emit_logs=False,
            streaming_emit_spans=False,
        )

        listener = _registered_listener(fake_spark)
        assert listener._log_emitter is None
        assert listener._emit_spans is False


class TestRuntimeContext:
    def test_runtime_ctx_on_root_span(self, otel_env):
        runtime_ctx = {
            "sdp.pipeline.id": "pipe-from-conf",
            "sdp.catalog": "my_catalog",
            "sdp.schema": "my_schema",
            "cloud.provider": "aws",
            "sdp.channel": "CURRENT",
            "sdp.execution.mode": "TRIGGERED",
            "code.filepath": "/Workspace/my_notebook.py",
        }
        handler, _ = _make_handler(otel_env, runtime_ctx=runtime_ctx)
        handler._emit_update_trace("upd-1", [
            _create_update_event(ts="2024-01-15T10:00:00.000Z"),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:05.000Z"),
        ])

        root = _span_named(otel_env, "sdp.pipeline.update")
        attrs = dict(root.attributes)
        # Runtime context should be present
        assert attrs["sdp.catalog"] == "my_catalog"
        assert attrs["sdp.schema"] == "my_schema"
        assert attrs["cloud.provider"] == "aws"
        assert attrs["sdp.channel"] == "CURRENT"
        assert attrs["sdp.execution.mode"] == "TRIGGERED"
        assert attrs["code.filepath"] == "/Workspace/my_notebook.py"
        # Event-derived attrs should override runtime for pipeline_id
        assert attrs["sdp.pipeline.id"] == "pipe-abc"  # from event origin, not "pipe-from-conf"

    def test_runtime_ctx_absent_gracefully(self, otel_env):
        handler, _ = _make_handler(otel_env)
        handler._emit_update_trace("upd-1", [
            _create_update_event(ts="2024-01-15T10:00:00.000Z"),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:05.000Z"),
        ])
        root = _span_named(otel_env, "sdp.pipeline.update")
        # Should not have runtime-only keys, but should still have event-derived ones
        assert root.attributes["sdp.pipeline.id"] == "pipe-abc"
        assert "sdp.catalog" not in root.attributes


class TestIsoToNs:
    @pytest.mark.parametrize("value", [None, ""])
    def test_empty_inputs(self, value):
        assert _iso_to_ns(value) is None

    def test_parses_and_preserves_precision(self):
        ns1 = _iso_to_ns("2024-01-15T10:00:00.000Z")
        ns2 = _iso_to_ns("2024-01-15T10:00:05.000Z")
        assert ns1 is not None
        assert ns2 is not None
        assert ns1 > 0
        assert ns2 - ns1 == 5_000_000_000

    def test_preserves_nanosecond_fraction_without_float_rounding(self):
        assert _iso_to_ns("1970-01-01T00:00:00.000000123Z") == 123
        assert (
            _iso_to_ns("2024-01-15T10:00:00.000000124Z")
            - _iso_to_ns("2024-01-15T10:00:00.000000123Z")
            == 1
        )


class TestMultipleFlows:
    def test_two_flows(self, otel_env):
        handler, _ = _make_handler(otel_env)
        events = [
            _create_update_event(ts="2024-01-15T10:00:00.000Z"),
            _flow_progress_event(
                "catalog.schema.users", "STARTING",
                "2024-01-15T10:00:01.000Z",
            ),
            _flow_progress_event(
                "catalog.schema.users", "COMPLETED",
                "2024-01-15T10:00:03.000Z",
                num_output_rows=100,
            ),
            _flow_progress_event(
                "catalog.schema.agg", "STARTING",
                "2024-01-15T10:00:03.500Z",
            ),
            _flow_progress_event(
                "catalog.schema.agg", "COMPLETED",
                "2024-01-15T10:00:07.500Z",
                num_output_rows=2, backlog_bytes=3370289,
            ),
            _update_progress_event("COMPLETED", "2024-01-15T10:00:08.000Z"),
        ]
        handler._emit_update_trace("upd-1", events)

        flow_spans = _flow_spans(otel_env)
        assert len(flow_spans) == 2
        names = {s.name for s in flow_spans}
        assert "sdp.flow.catalog.schema.users" in names
        assert "sdp.flow.catalog.schema.agg" in names
