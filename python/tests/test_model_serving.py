"""Tests for Databricks custom model serving instrumentation."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from opentelemetry.sdk._logs.export import LogExporter, LogExportResult
from opentelemetry.sdk.metrics.export import MetricExporter, MetricExportResult
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind

import pyspark_otel._model_serving_providers as model_serving_providers
import pyspark_otel.model_serving as model_serving
from pyspark_otel._export_plan import primary_signal_export_plan
from pyspark_otel._zerobus import zerobus_telemetry_sdk_name
from pyspark_otel.resource import DatabricksModelServingResourceDetector, DatabricksResourceDetector
from pyspark_otel.telemetry_schema import TELEMETRY_SCHEMA_URL


class _FakeColumn:
    def __init__(self, values):
        self._values = values
        self.iloc = self

    def __getitem__(self, index):
        return self._values[index]


class _FakeDataFrame:
    def __init__(self, records):
        self._records = records
        self.columns = list(records[0]) if records else []

    def __len__(self):
        return len(self._records)

    def __getitem__(self, key):
        return _FakeColumn([record.get(key) for record in self._records])

    def drop(self, *, columns, errors="raise"):
        if errors != "ignore":
            missing = [column for column in columns if column not in self.columns]
            if missing:
                raise KeyError(missing)
        stripped = [{key: value for key, value in record.items() if key not in columns} for record in self._records]
        return _FakeDataFrame(stripped)


class _FakeSpanExporter(SpanExporter):
    def export(self, spans):
        return SpanExportResult.SUCCESS

    def shutdown(self):
        pass

    def force_flush(self, timeout_millis=30000):
        return True


class _FakeMetricExporter(MetricExporter):
    def export(self, metrics_data, timeout_millis=30000, **kwargs):
        return MetricExportResult.SUCCESS

    def shutdown(self, timeout_millis=30000, **kwargs):
        pass

    def force_flush(self, timeout_millis=30000):
        return True


class _FakeLogExporter(LogExporter):
    def __init__(self, exported):
        self.exported = exported

    def export(self, batch):
        self.exported.extend(batch)
        return LogExportResult.SUCCESS

    def shutdown(self):
        pass

    def force_flush(self, timeout_millis=30000):
        return True


def _capture_model_serving_exporters(monkeypatch, *, exported_logs=None):
    calls = []

    def fake_make_exporter(plan):
        calls.append((plan.signal, plan.endpoint, dict(plan.headers)))
        if plan.signal == "metrics":
            return _FakeMetricExporter(), ""
        if plan.signal == "logs":
            return _FakeLogExporter(exported_logs if exported_logs is not None else []), ""
        return _FakeSpanExporter(), ""

    monkeypatch.setattr(model_serving_providers, "make_exporter_from_plan", fake_make_exporter)
    return calls


def _model_serving_handle(**overrides):
    defaults = {
        "resource": object(),
        "endpoint": "",
        "protocol": "http/protobuf",
        "traces_enabled": True,
        "metrics_enabled": True,
        "logs_enabled": True,
    }
    return model_serving.ModelServingOtelHandle(**{**defaults, **overrides})


def _in_memory_tracer_provider():
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


def test_model_serving_detector_uses_databricks_endpoint_keys(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com")
    monkeypatch.setenv("DATABRICKS_WORKSPACE_ID", "12345")
    monkeypatch.setenv("AWS_REGION", "us-west-2")

    attrs = DatabricksModelServingResourceDetector(
        endpoint_id="endpoint-id",
        endpoint_name="custom-endpoint",
        served_entity_name="served-model",
        model_name="main.default.model",
        model_version="7",
        workload_type="CPU",
        workload_size="Small",
    ).detect_attributes()

    assert attrs["service.name"] == "custom-endpoint"
    assert attrs["databricks.compute.type"] == "model_serving"
    assert attrs["databricks.surface"] == "model_serving"
    assert attrs["databricks.model_serving.endpoint.id"] == "endpoint-id"
    assert attrs["databricks.model_serving.endpoint.name"] == "custom-endpoint"
    assert attrs["databricks.model_serving.served_entity.name"] == "served-model"
    assert attrs["databricks.model_serving.model.name"] == "main.default.model"
    assert attrs["databricks.model_serving.model.version"] == "7"
    assert attrs["databricks.model_serving.workload.type"] == "CPU"
    assert attrs["databricks.model_serving.workload.size"] == "Small"
    assert attrs["databricks.workspace.id"] == "12345"
    assert attrs["databricks.workspace.url"] == "https://workspace.example.com"
    assert attrs["cloud.region"] == "us-west-2"
    assert "process.pid" not in attrs
    assert "worker.pid" not in attrs
    assert "service.instance.id" not in attrs


def test_general_databricks_detector_adds_serving_attrs_only_with_marker(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com")
    monkeypatch.delenv("DATABRICKS_MODEL_SERVING_ENDPOINT_NAME", raising=False)
    monkeypatch.delenv("DATABRICKS_MODEL_SERVING_MODEL_NAME", raising=False)

    attrs = DatabricksResourceDetector(None).detect_attributes()
    assert attrs["databricks.workspace.url"] == "https://workspace.example.com"
    assert "databricks.surface" not in attrs
    assert "databricks.model_serving.endpoint.name" not in attrs

    monkeypatch.setenv("DATABRICKS_MODEL_SERVING_ENDPOINT_NAME", "custom-endpoint")
    attrs = DatabricksResourceDetector(None).detect_attributes()
    assert attrs["databricks.model_serving.endpoint.name"] == "custom-endpoint"
    assert attrs["databricks.surface"] == "model_serving"


def test_model_serving_exporter_omits_endpoint_for_sdk_defaults(monkeypatch):
    captured = {}

    class _FakeExporter:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(
        model_serving_providers.importlib,
        "import_module",
        lambda _name: SimpleNamespace(OTLPSpanExporter=_FakeExporter),
    )

    exporter, endpoint = model_serving_providers.make_exporter_from_plan(
        primary_signal_export_plan(
            "traces",
            endpoint="",
            protocol="http/protobuf",
            headers={},
            timeout=None,
            transport=None,
        )
    )

    assert exporter is not None
    assert endpoint == ""
    assert "endpoint" not in captured
    assert captured["headers"] == {}


def test_model_serving_handle_prefers_stored_providers(monkeypatch):
    local_tracer = object()
    local_meter = object()
    local_logger = MagicMock()
    tracer_provider = MagicMock()
    meter_provider = MagicMock()
    logger_provider = MagicMock()
    tracer_provider.get_tracer.return_value = local_tracer
    meter_provider.get_meter.return_value = local_meter
    logger_provider.get_logger.return_value = local_logger
    global_get_tracer = MagicMock(return_value=object())
    global_get_meter = MagicMock(return_value=object())
    global_get_logger = MagicMock(return_value=MagicMock())

    monkeypatch.setattr("opentelemetry.trace.get_tracer", global_get_tracer)
    monkeypatch.setattr("opentelemetry.metrics.get_meter", global_get_meter)
    monkeypatch.setattr("opentelemetry._logs.get_logger", global_get_logger)

    handle = _model_serving_handle(
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
        logger_provider=logger_provider,
    )

    assert handle.tracer("test.model", "1.2.3") is local_tracer
    assert handle.meter("test.model", "1.2.3") is local_meter
    assert handle.logger("test.model", "1.2.3") is local_logger
    tracer_provider.get_tracer.assert_called_once_with("test.model", "1.2.3", schema_url=TELEMETRY_SCHEMA_URL)
    meter_provider.get_meter.assert_called_once_with("test.model", "1.2.3", schema_url=TELEMETRY_SCHEMA_URL)
    logger_provider.get_logger.assert_called_once_with("test.model", "1.2.3", schema_url=TELEMETRY_SCHEMA_URL)

    logger_provider.get_logger.reset_mock()
    handle.log("prediction received", name="test.model", event_name="model.predict")

    logger_provider.get_logger.assert_called_once_with("test.model", None, schema_url=TELEMETRY_SCHEMA_URL)
    local_logger.emit.assert_called_once()
    assert local_logger.emit.call_args.kwargs["body"] == "prediction received"
    assert local_logger.emit.call_args.kwargs["event_name"] == "model.predict"
    global_get_tracer.assert_not_called()
    global_get_meter.assert_not_called()
    global_get_logger.assert_not_called()


def test_shutdown_locked_clears_globals_when_provider_shutdown_raises(monkeypatch):
    model_serving._handle = object()
    model_serving._tracer_provider = object()
    model_serving._meter_provider = object()
    model_serving._logger_provider = object()
    model_serving._logging_handler = object()
    monkeypatch.setattr(
        model_serving,
        "shutdown_model_serving_providers",
        lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("shutdown failed")),
    )

    with pytest.raises(RuntimeError, match="shutdown failed"):
        model_serving._shutdown_locked(active_only=False)

    assert model_serving._handle is None
    assert model_serving._tracer_provider is None
    assert model_serving._meter_provider is None
    assert model_serving._logger_provider is None
    assert model_serving._logging_handler is None


def test_inject_model_serving_trace_context_adds_payload_fields_without_mutating():
    provider, _exporter = _in_memory_tracer_provider()
    tracer = provider.get_tracer("test.client")
    records = [{"value": 1.0}]

    with tracer.start_as_current_span("client invoke", kind=SpanKind.CLIENT):
        injected = model_serving.inject_model_serving_trace_context(records)

    assert records == [{"value": 1.0}]
    assert injected[0]["value"] == 1.0
    assert injected[0][model_serving.MODEL_SERVING_TRACEPARENT_FIELD].startswith("00-")
    assert model_serving.MODEL_SERVING_TRACESTATE_FIELD not in injected[0]


def test_strip_model_serving_trace_context_removes_payload_fields():
    records = [
        {
            "value": 1.0,
            model_serving.MODEL_SERVING_TRACEPARENT_FIELD: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
            model_serving.MODEL_SERVING_TRACESTATE_FIELD: "vendor=value",
            model_serving.MODEL_SERVING_BAGGAGE_FIELD: "tenant=abc",
        }
    ]

    stripped = model_serving.strip_model_serving_trace_context(records)

    assert stripped == [{"value": 1.0}]
    assert model_serving.MODEL_SERVING_TRACEPARENT_FIELD in records[0]


def test_extract_model_serving_trace_context_supports_dataframe_like_input():
    provider, exporter = _in_memory_tracer_provider()
    client_tracer = provider.get_tracer("test.client")
    server_tracer = provider.get_tracer("test.server")

    with client_tracer.start_as_current_span("client invoke", kind=SpanKind.CLIENT) as client_span:
        record = model_serving.inject_model_serving_trace_context({"value": 1.0})
        model_input = _FakeDataFrame([record])
        parent_context = model_serving.extract_model_serving_trace_context(model_input)
        features = model_serving.strip_model_serving_trace_context(model_input)

        with server_tracer.start_as_current_span(
            "model_serving.predict",
            context=parent_context,
            kind=SpanKind.SERVER,
        ):
            pass

    spans = {span.name: span for span in exporter.get_finished_spans()}
    server_span = spans["model_serving.predict"]

    assert features.columns == ["value"]
    assert server_span.context.trace_id == client_span.context.trace_id
    assert server_span.parent.span_id == client_span.context.span_id
    assert server_span.kind == SpanKind.SERVER


def test_traced_model_serving_predict_uses_payload_context_as_server_parent():
    provider, exporter = _in_memory_tracer_provider()
    client_tracer = provider.get_tracer("test.client")
    handle = _model_serving_handle(
        metrics_enabled=False,
        logs_enabled=False,
        tracer_provider=provider,
    )

    with client_tracer.start_as_current_span("client invoke", kind=SpanKind.CLIENT) as client_span:
        records = model_serving.inject_model_serving_trace_context([{"value": 1.0}])

        with model_serving.traced_model_serving_predict(
            handle,
            records,
            attributes={"model.input.rows": 1},
        ) as (features, span):
            assert features == [{"value": 1.0}]
            span.set_attribute("test.marker", "inside")

    spans = {span.name: span for span in exporter.get_finished_spans()}
    server_span = spans["model_serving.predict"]

    assert server_span.context.trace_id == client_span.context.trace_id
    assert server_span.parent.span_id == client_span.context.span_id
    assert server_span.kind == SpanKind.SERVER
    attributes = dict(server_span.attributes or {})
    assert attributes["model.input.rows"] == 1
    assert attributes["test.marker"] == "inside"
    assert "databricks.model_serving.trace_context.carrier" not in attributes


def test_traced_model_serving_predict_records_exception_on_server_span():
    provider, exporter = _in_memory_tracer_provider()
    handle = _model_serving_handle(
        metrics_enabled=False,
        logs_enabled=False,
        tracer_provider=provider,
    )

    with pytest.raises(ValueError, match="bad prediction"):
        with model_serving.traced_model_serving_predict(handle, {"value": 1.0}):
            raise ValueError("bad prediction")

    span = exporter.get_finished_spans()[0]
    assert span.status.status_code.name == "ERROR"
    assert span.events
    assert span.events[0].name == "exception"


def test_model_serving_endpoint_telemetry_config_returns_endpoint_payload():
    assert model_serving.model_serving_endpoint_telemetry_config("main.otel") == {
        "telemetry_config": {
            "table_names": {
                "traces_table": "main.otel.otel_spans",
                "logs_table": "main.otel.otel_logs",
                "metrics_table": "main.otel.otel_metrics",
            }
        }
    }


def test_instrument_model_serving_returns_resource_and_configures_signals(monkeypatch):
    exported_logs = []
    calls = _capture_model_serving_exporters(monkeypatch, exported_logs=exported_logs)

    handle = model_serving.instrument_model_serving(
        endpoint_id="endpoint-id",
        endpoint_name="custom-endpoint",
        workspace_host="workspace.example.com",
        served_entity_name="served-model",
        model_name="main.default.model",
        model_version="7",
        export_interval_millis=600000,
    )
    try:
        attrs = dict(handle.resource.attributes)
        assert attrs["service.name"] == "custom-endpoint"
        assert attrs["databricks.surface"] == "model_serving"
        assert attrs["databricks.model_serving.endpoint.id"] == "endpoint-id"
        assert attrs["databricks.model_serving.endpoint.name"] == "custom-endpoint"
        assert attrs["databricks.workspace.url"] == "https://workspace.example.com"
        assert attrs["databricks.model_serving.model.name"] == "main.default.model"
        assert attrs["telemetry.sdk.name"] == zerobus_telemetry_sdk_name()

        with handle.tracer("test.model").start_as_current_span("predict"):
            handle.log("prediction received", attributes={"model.input.rows": 2})
            handle.log("prediction finished", event_name="model.predict.finished")
            pass
        handle.meter("test.model").create_counter("prediction_count").add(1)
        handle.force_flush()
    finally:
        handle.shutdown()

    assert [call[0] for call in calls] == ["traces", "metrics", "logs"]
    assert all(call[1] == "" for call in calls)
    assert exported_logs
    assert exported_logs[0].log_record.body == "prediction received"
    assert exported_logs[0].log_record.trace_id
    assert exported_logs[0].log_record.span_id
    assert exported_logs[1].log_record.event_name == "model.predict.finished"
    assert "event.name" not in exported_logs[1].log_record.attributes


def test_instrument_model_serving_preserves_user_sdk_resource_attribute(monkeypatch):
    _capture_model_serving_exporters(monkeypatch)

    handle = model_serving.instrument_model_serving(
        endpoint_id="endpoint-id",
        endpoint_name="custom-endpoint",
        resource_attributes={"telemetry.sdk.name": "custom-sdk"},
    )
    try:
        assert handle.resource.attributes["telemetry.sdk.name"] == "custom-sdk"
    finally:
        handle.shutdown()


def test_instrument_model_serving_destination_routes_to_databricks_tables(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com")
    monkeypatch.setattr("pyspark_otel.config.OtelHandle._auto_validate", lambda self, raise_on_error=False: None)
    monkeypatch.setattr(
        "pyspark_otel._export_common.resolve_auth_headers",
        lambda spark_session, config, endpoint: {"Authorization": "Bearer model-token"},
    )

    calls = _capture_model_serving_exporters(monkeypatch)

    handle = model_serving.instrument_model_serving(
        destination="main.otel",
        service_name="model-serving-demo",
        export_interval_millis=600000,
    )
    try:
        assert handle.endpoint == "https://workspace.example.com/api/2.0/otel"
        assert handle.config is not None
        assert handle.config.tables.traces == "main.otel.otel_spans"
        assert handle.config.tables.logs == "main.otel.otel_logs"
        assert handle.config.tables.metrics == "main.otel.otel_metrics"

        by_signal = {signal: (endpoint, headers) for signal, endpoint, headers in calls}
        assert set(by_signal) == {"traces", "metrics", "logs"}
        assert all(
            endpoint == "https://workspace.example.com/api/2.0/otel"
            for endpoint, _headers in by_signal.values()
        )
        assert by_signal["traces"][1]["X-Databricks-UC-Table-Name"] == "main.otel.otel_spans"
        assert by_signal["logs"][1]["X-Databricks-UC-Table-Name"] == "main.otel.otel_logs"
        assert by_signal["metrics"][1]["X-Databricks-UC-Table-Name"] == "main.otel.otel_metrics"
        assert all(headers["Authorization"] == "Bearer model-token" for _endpoint, headers in by_signal.values())
    finally:
        handle.shutdown()


def test_instrument_model_serving_validation_off_skips_setup_probe(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com")
    auto_validate = MagicMock()
    monkeypatch.setattr("pyspark_otel.config.OtelHandle._auto_validate", auto_validate)
    monkeypatch.setattr(
        "pyspark_otel._export_common.resolve_auth_headers",
        lambda spark_session, config, endpoint: {"Authorization": "Bearer model-token"},
    )
    _capture_model_serving_exporters(monkeypatch)

    handle = model_serving.instrument_model_serving(
        destination="main.otel",
        service_name="model-serving-demo",
        validation="off",
    )
    try:
        auto_validate.assert_not_called()
    finally:
        handle.shutdown()


def test_instrument_model_serving_validation_failure_does_not_publish_dead_handle(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com")
    monkeypatch.setattr(
        "pyspark_otel._export_common.resolve_auth_headers",
        lambda spark_session, config, endpoint: {"Authorization": "Bearer model-token"},
    )
    monkeypatch.setattr(
        "pyspark_otel.config.OtelHandle._auto_validate",
        lambda self, raise_on_error=False: (_ for _ in ()).throw(RuntimeError("probe failed")),
    )
    _capture_model_serving_exporters(monkeypatch)

    with pytest.raises(RuntimeError, match="probe failed"):
        model_serving.instrument_model_serving(destination="main.otel", validation="raise")

    assert model_serving._handle is None
    assert model_serving._tracer_provider is None
    assert model_serving._meter_provider is None
    assert model_serving._logger_provider is None


def test_instrument_model_serving_destination_requires_endpoint(monkeypatch):
    for key in (
        "DATABRICKS_HOST",
        "PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "DATABRICKS_CONFIG_PROFILE",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr("pyspark_otel._export_auth._databricks_sdk_config", lambda profile="": None)

    with pytest.raises(ValueError, match="No OTLP endpoint configured"):
        model_serving.instrument_model_serving(destination="main.otel")
