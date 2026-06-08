"""Tests for Volume-backed JSON exporters."""

from __future__ import annotations

import json
import logging
from types import SimpleNamespace

import pytest
from opentelemetry import trace
from opentelemetry.sdk.metrics._internal.point import (
    Metric,
    MetricsData,
    NumberDataPoint,
    ResourceMetrics,
    ScopeMetrics,
    Sum,
)
from opentelemetry.sdk.metrics.export import AggregationTemporality, MetricExportResult
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace.export import SpanExportResult
from opentelemetry.sdk.util.instrumentation import InstrumentationScope

try:
    from opentelemetry.sdk._logs import LogRecord, SeverityNumber
except ImportError:
    from opentelemetry.sdk._logs._internal import LogRecord, SeverityNumber

try:
    from opentelemetry.sdk._logs.export import LogExportResult
except ImportError:
    try:
        from opentelemetry.sdk._logs.export import LogRecordExportResult as LogExportResult
    except ImportError:
        from opentelemetry.sdk._logs._internal.export import LogRecordExportResult as LogExportResult

from pyspark_otel_tools import volume_export
from pyspark_otel_tools.volume_export import (
    DatabricksVolumeLogExporter,
    DatabricksVolumeMetricExporter,
    DatabricksVolumeTraceExporter,
    configure_volume_log_export,
    create_databricks_volume_log_exporter,
    unconfigure_volume_log_export,
)


def _build_metrics_data() -> MetricsData:
    point = NumberDataPoint(
        attributes={"pipeline.id": "demo"},
        start_time_unix_nano=1,
        time_unix_nano=2,
        value=7,
    )
    metric = Metric(
        name="spark.rows.output",
        description="rows emitted",
        unit="1",
        data=Sum(
            data_points=[point],
            aggregation_temporality=AggregationTemporality.CUMULATIVE,
            is_monotonic=True,
        ),
    )
    scope_metrics = ScopeMetrics(
        scope=InstrumentationScope("tests.volume_export"),
        metrics=[metric],
        schema_url="",
    )
    resource_metrics = ResourceMetrics(
        resource=Resource.create({"service.name": "pyspark-otel-tests"}),
        scope_metrics=[scope_metrics],
        schema_url="",
    )
    return MetricsData(resource_metrics=[resource_metrics])


def _single_jsonl_payload(tmp_path, prefix):
    files = list(tmp_path.glob(f"{prefix}-*.jsonl"))
    assert len(files) == 1
    return json.loads(files[0].read_text(encoding="utf-8").splitlines()[0])


def test_create_volume_log_exporter_validates_directory(tmp_path):
    exporter = create_databricks_volume_log_exporter(tmp_path)
    assert isinstance(exporter, DatabricksVolumeLogExporter)

    with pytest.raises(ValueError):
        create_databricks_volume_log_exporter(None)

    with pytest.raises(FileNotFoundError):
        create_databricks_volume_log_exporter(tmp_path / "missing")

    not_a_dir = tmp_path / "file"
    not_a_dir.write_text("x", encoding="utf-8")
    with pytest.raises(NotADirectoryError):
        create_databricks_volume_log_exporter(not_a_dir)


def test_volume_serialization_helpers_cover_common_otel_shapes():
    from dataclasses import dataclass

    @dataclass
    class Payload:
        raw: bytes
        values: set[int]

    assert volume_export._hex_id(0x123, 8) == "00000123"
    assert volume_export._hex_id(b"\x01\x02", 8) == "00000102"
    assert volume_export._hex_id(None, 8) is None
    assert volume_export._hex_id(SimpleNamespace(hex=lambda: "abc"), 8) == "00000abc"
    assert volume_export._hex_id(SimpleNamespace(hex=lambda: (_ for _ in ()).throw(RuntimeError("bad"))), 8).startswith(
        "namespace"
    )
    assert volume_export._jsonable(SimpleNamespace(value="enum-value")) == "enum-value"
    assert volume_export._serialize_line("already\n") == "already\n"
    assert volume_export._serialize_line({"b": 2, "a": Payload(raw=b"\x0f", values={1})}) in {
        '{"a": {"raw": "0f", "values": [1]}, "b": 2}\n',
    }


def test_normalize_dir_rejects_unwritable_directory(tmp_path, monkeypatch):
    monkeypatch.setattr(volume_export.os, "access", lambda path, mode: False)

    with pytest.raises(PermissionError):
        volume_export._normalize_dir(tmp_path, param_name="output_dir")


def test_volume_writer_removes_temp_file_when_replace_fails(tmp_path, monkeypatch):
    removed = []
    writer = volume_export._VolumeWriter(tmp_path, prefix="logs")

    monkeypatch.setattr(
        volume_export.os,
        "replace",
        lambda *_args: (_ for _ in ()).throw(RuntimeError("replace failed")),
    )
    monkeypatch.setattr(volume_export.os, "unlink", lambda path: removed.append(path))

    with pytest.raises(RuntimeError, match="replace failed"):
        writer.write_lines(["payload\n"])

    assert removed


def test_log_exporter_writes_jsonl(tmp_path):
    exporter = DatabricksVolumeLogExporter(tmp_path)
    record = LogRecord(
        timestamp=1234567890,
        observed_timestamp=1234567891,
        trace_id=0x1234,
        span_id=0x5678,
        severity_text="INFO",
        severity_number=SeverityNumber.INFO,
        body="Test message",
        attributes={"spark.app.id": "app-123"},
    )

    result = exporter.export([record])

    assert result == LogExportResult.SUCCESS
    payload = _single_jsonl_payload(tmp_path, "logs")
    assert payload["body"] == "Test message"
    assert payload["attributes"]["spark.app.id"] == "app-123"
    assert payload["trace_id"].endswith("1234")
    assert payload["span_id"].endswith("5678")


def test_log_exporter_empty_batch_and_wrapped_log_record(tmp_path):
    exporter = DatabricksVolumeLogExporter(tmp_path)
    record = LogRecord(timestamp=1, severity_text="INFO", severity_number=SeverityNumber.INFO, body={"ok": True})

    assert exporter.export([]) == LogExportResult.SUCCESS
    assert exporter.export([SimpleNamespace(log_record=record)]) == LogExportResult.SUCCESS

    payload = _single_jsonl_payload(tmp_path, "logs")
    assert payload["body"] == {"ok": True}


def test_log_exporter_returns_failure_when_formatter_raises(tmp_path):
    exporter = DatabricksVolumeLogExporter(tmp_path, formatter=lambda _: (_ for _ in ()).throw(RuntimeError("boom")))
    record = LogRecord(
        timestamp=1,
        severity_text="ERROR",
        severity_number=SeverityNumber.ERROR,
        body="bad",
    )

    result = exporter.export([record])

    assert result == LogExportResult.FAILURE
    assert list(tmp_path.glob("logs-*.jsonl")) == []


def test_trace_exporter_writes_jsonl(tmp_path, otel_env):
    tracer = trace.get_tracer("tests.volume_export")
    with tracer.start_as_current_span("volume-span") as span:
        span.set_attribute("spark.operation", "collect")

    exporter = DatabricksVolumeTraceExporter(tmp_path)
    result = exporter.export(otel_env.get_finished_spans())

    assert result == SpanExportResult.SUCCESS
    payload = _single_jsonl_payload(tmp_path, "traces")
    assert payload["name"] == "volume-span"
    assert payload["attributes"]["spark.operation"] == "collect"


def test_trace_formatter_uses_to_json_when_available():
    assert volume_export.default_volume_trace_formatter(
        SimpleNamespace(to_json=lambda: '{"name": "json-span"}')
    ) == {"name": "json-span"}
    assert volume_export.default_volume_trace_formatter(
        SimpleNamespace(to_json=lambda: {"name": "dict-span"})
    ) == {"name": "dict-span"}


def test_default_volume_trace_formatter_falls_back_after_bad_to_json():
    span = SimpleNamespace(
        name="fallback",
        to_json=lambda: (_ for _ in ()).throw(RuntimeError("bad json")),
        context=SimpleNamespace(trace_id=1, span_id=2),
        parent=SimpleNamespace(span_id=3),
        kind=SimpleNamespace(name="CLIENT"),
        start_time=10,
        end_time=20,
        attributes={"a": 1},
        events=[SimpleNamespace(name="event")],
        links=[],
        status=SimpleNamespace(status_code="OK"),
        resource=SimpleNamespace(attributes={"service.name": "svc"}),
        instrumentation_scope=SimpleNamespace(name="scope"),
    )

    payload = volume_export.default_volume_trace_formatter(span)

    assert payload["name"] == "fallback"
    assert payload["trace_id"].endswith("1")
    assert payload["parent_span_id"].endswith("3")
    assert payload["kind"] == "CLIENT"
    assert payload["resource"]["service.name"] == "svc"


def test_trace_exporter_empty_and_failure_paths(tmp_path):
    exporter = DatabricksVolumeTraceExporter(tmp_path, formatter=lambda span: {"name": span.name})
    assert exporter.export([]) == SpanExportResult.SUCCESS

    failing = DatabricksVolumeTraceExporter(
        tmp_path,
        formatter=lambda _span: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    assert failing.export([SimpleNamespace(name="bad")]) == SpanExportResult.FAILURE


def test_metric_exporter_writes_jsonl(tmp_path):
    exporter = DatabricksVolumeMetricExporter(tmp_path)

    result = exporter.export(_build_metrics_data())

    assert result == MetricExportResult.SUCCESS
    payload = _single_jsonl_payload(tmp_path, "metrics")
    metric = payload["resource_metrics"][0]["scope_metrics"][0]["metrics"][0]
    point = metric["data"]["data_points"][0]
    assert metric["name"] == "spark.rows.output"
    assert point["value"] == 7
    assert point["attributes"]["pipeline.id"] == "demo"
    assert exporter.get_preferred_temporality() == {}
    assert exporter.force_flush() is True
    assert exporter.shutdown() is None


def test_metric_exporter_failure_path(tmp_path):
    exporter = DatabricksVolumeMetricExporter(
        tmp_path,
        formatter=lambda _metrics: (_ for _ in ()).throw(RuntimeError("boom")),
    )

    assert exporter.export(_build_metrics_data()) == MetricExportResult.FAILURE


@pytest.mark.parametrize(
    ("logger_name", "message", "expected_logger"),
    [
        (None, "root logger message", "root"),
        ("my.volume.test", "named logger message", "my.volume.test"),
    ],
)
def test_configure_volume_log_export_writes_log_record(tmp_path, logger_name, message, expected_logger):
    logger = logging.getLogger(logger_name)
    original_level = logger.level

    try:
        configure_volume_log_export(tmp_path, logger_name=logger_name)
        logger.info(message)
    finally:
        unconfigure_volume_log_export()
        logger.setLevel(original_level)

    payload = _single_jsonl_payload(tmp_path, "logs")
    assert payload["body"] == message
    assert payload["attributes"]["logger.name"] == expected_logger


def test_configure_volume_log_export_replaces_existing_handler_and_ignores_close_errors(tmp_path):
    first = configure_volume_log_export(tmp_path, logger_name="replace.volume.test")
    original_close = first.close
    first.close = lambda: (_ for _ in ()).throw(RuntimeError("close failed"))

    try:
        second = configure_volume_log_export(tmp_path, logger_name="replace.volume.test")
    finally:
        first.close = original_close
        unconfigure_volume_log_export()

    assert second is not first


def test_volume_log_handler_handles_formatter_errors(tmp_path, monkeypatch):
    handler = volume_export.VolumeLogHandler(
        tmp_path,
        formatter=lambda _record: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    handled = []
    monkeypatch.setattr(handler, "handleError", lambda record: handled.append(record.getMessage()))

    handler.emit(logging.makeLogRecord({"msg": "bad record", "levelno": logging.INFO, "levelname": "INFO"}))

    assert handled == ["bad record"]
    assert list(tmp_path.glob("logs-*.jsonl")) == []
