import gc
import json
import weakref
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from opentelemetry import trace
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import InMemoryLogRecordExporter, SimpleLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor

import pyspark_otel._streaming_events as streaming_events_mod
import pyspark_otel._streaming_metrics as streaming_metrics_mod
import pyspark_otel._streaming_providers as streaming_providers_mod
import pyspark_otel.readstream as readstream_mod
import pyspark_otel.streaming as streaming_mod
from pyspark_otel.config import DatabricksTables, OtelAuthConfig, OtelConfig
from tests.conftest import InMemorySpanExporter, _reset_otel_globals
from tests.fakes import FailingStreams, FakeSparkSession


def _stub_streaming_exports(monkeypatch, unconfigure_calls=None):
    for module, signal in (
        ("trace_export", "trace"),
        ("log_export", "log"),
        ("metric_export", "metric"),
    ):
        monkeypatch.setattr(f"pyspark_otel.{module}.configure_{signal}_export", lambda *a, **kw: None)
        if unconfigure_calls is not None:
            monkeypatch.setattr(
                f"pyspark_otel.{module}.unconfigure_{signal}_export",
                lambda signal=signal: unconfigure_calls.append(signal),
            )


@pytest.fixture(autouse=True)
def reset_streaming_state():
    _reset_otel_globals()
    streaming_mod._listener = None
    streaming_mod._listener_generation = 0
    streaming_mod._metrics_recorder = None
    streaming_mod._metrics_recorder_meter = None
    readstream_mod.uninstrument_readstream_options()
    yield
    streaming_mod._listener = None
    streaming_mod._listener_generation = 0
    streaming_mod._metrics_recorder = None
    streaming_mod._metrics_recorder_meter = None
    readstream_mod.uninstrument_readstream_options()
    _reset_otel_globals()


@pytest.fixture
def streaming_sdk(monkeypatch):
    _reset_otel_globals()
    resource = Resource.create(
        {
            "service.name": "streaming-test",
            "spark.app.name": "streaming-app",
            "databricks.workspace.id": "123456",
            "databricks.cluster.id": "cluster-123",
        }
    )

    span_exporter = InMemorySpanExporter()
    tracer_provider = TracerProvider(resource=resource)
    tracer_provider.add_span_processor(SimpleSpanProcessor(span_exporter))

    log_exporter = InMemoryLogRecordExporter()
    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(SimpleLogRecordProcessor(log_exporter))

    metric_reader = InMemoryMetricReader()
    meter_provider = MeterProvider(resource=resource, metric_readers=[metric_reader])

    trace.set_tracer_provider(tracer_provider)

    from opentelemetry._logs import set_logger_provider
    set_logger_provider(logger_provider)

    from opentelemetry.metrics import set_meter_provider
    set_meter_provider(meter_provider)

    _stub_streaming_exports(monkeypatch)

    yield {
        "span_exporter": span_exporter,
        "tracer_provider": tracer_provider,
        "log_exporter": log_exporter,
        "logger_provider": logger_provider,
        "metric_reader": metric_reader,
        "meter_provider": meter_provider,
    }

    logger_provider.shutdown()
    meter_provider.shutdown()
    tracer_provider.shutdown()


def _streaming_config() -> OtelConfig:
    return OtelConfig(
        endpoint="https://workspace.cloud.databricks.com/api/2.0/otel",
        service_name="streaming-test",
        tables=DatabricksTables(
            traces="main.otel.otel_spans",
            logs="main.otel.otel_logs",
            metrics="main.otel.otel_metrics",
        ),
        auth=OtelAuthConfig(mode="none"),
    )


def _started_event():
    return SimpleNamespace(
        id="query-1",
        runId="run-1",
        name="orders",
        timestamp="2024-01-15T10:00:00Z",
    )


def _idle_event():
    return SimpleNamespace(
        id="query-1",
        runId="run-1",
        timestamp="2024-01-15T10:00:07Z",
    )


def _terminated_event():
    return SimpleNamespace(
        id="query-1",
        runId="run-1",
        exception="boom",
        errorClassOnException="STREAM_FAILED",
    )


def test_remove_listener_locked_handles_missing_and_failing_remove(caplog):
    spark = FakeSparkSession()

    streaming_mod._listener = None
    streaming_mod._remove_listener_locked(spark)

    listener = object()
    streaming_mod._listener = listener
    spark.streams.removeListener = lambda _listener: (_ for _ in ()).throw(RuntimeError("already removed"))

    caplog.set_level("WARNING", logger="pyspark.otel.streaming")
    streaming_mod._remove_listener_locked(spark)

    assert streaming_mod._listener is None
    assert "Failed to remove streaming query listener" in caplog.text


def test_provider_helpers_select_local_global_or_fallback(monkeypatch):
    class _Provider:
        def get_tracer(self, name, version=None, **kwargs):
            return ("tracer", name, version, kwargs)

        def get_meter(self, name, version=None, **kwargs):
            return ("meter", name, version, kwargs)

        def get_logger(self, name, version=None, **kwargs):
            return ("logger", name, version, kwargs)

    provider = _Provider()
    streaming_providers_mod._set_streaming_local_providers(
        tracer_provider=provider,
        meter_provider=provider,
        logger_provider=provider,
    )

    assert streaming_providers_mod._get_otel_tracer()[0] == "tracer"
    assert streaming_providers_mod._get_otel_meter()[0] == "meter"
    assert streaming_providers_mod._get_otel_logger()[0] == "logger"
    assert streaming_providers_mod._get_local_provider("unknown") is None

    streaming_providers_mod._set_streaming_local_providers()
    assert streaming_providers_mod._get_otel_instrument(
        local_accessor_name="missing",
        global_factory=lambda: "global",
        factory_name="get_meter",
        instrument_name="scope",
        fallback="fallback",
    ) == "global"
    assert streaming_providers_mod._get_otel_instrument(
        local_accessor_name="missing",
        global_factory=None,
        factory_name="get_meter",
        instrument_name="scope",
        fallback="fallback",
    ) == "fallback"


def test_provider_changed_or_active_tracks_changed_and_reused_providers():
    before = object()
    after = object()

    assert streaming_providers_mod._provider_changed_or_active(before, None, None) is None
    assert streaming_providers_mod._provider_changed_or_active(before, after, None) is after
    assert streaming_providers_mod._provider_changed_or_active(before, before, before) is before
    assert streaming_providers_mod._provider_changed_or_active(before, before, None) is None


def test_streaming_value_and_attribute_helpers(monkeypatch):
    attrs = {}
    streaming_events_mod._set_attr(attrs, "finite", 1.5)
    streaming_events_mod._set_attr(attrs, "nan", float("nan"))
    streaming_events_mod._set_attr(attrs, "obj", {"a": 1})

    assert attrs["finite"] == 1.5
    assert "nan" not in attrs
    assert attrs["obj"] == '{"a":1}'
    assert streaming_events_mod._value({"x": 1}, "x") == 1
    assert streaming_events_mod._value(SimpleNamespace(x=2), "x") == 2
    assert streaming_events_mod._value(None, "x", "default") == "default"
    assert streaming_events_mod._mapping_get({"x": 1}, "x") == 1
    assert streaming_events_mod._mapping_get(object(), "x", "default") == "default"
    assert streaming_events_mod._sequence(None) == []
    assert streaming_events_mod._sequence((1, 2)) == [1, 2]
    assert streaming_events_mod._int_value(True) is None
    assert streaming_events_mod._int_value("bad") is None
    assert streaming_events_mod._float_value(False) is None
    assert streaming_events_mod._float_value("nan") is None
    assert streaming_events_mod._camel_to_snake("inputRowsPerSecond") == "input_rows_per_second"

    monkeypatch.setattr(streaming_events_mod.time, "time_ns", lambda: 123)
    assert streaming_events_mod._timestamp_nanos("bad") == 123


def test_progress_json_uses_property_or_safe_fallback():
    class _Progress:
        id = "query"
        runId = "run"
        name = "orders"
        timestamp = "2024-01-15T10:00:00Z"
        batchId = 7
        batchDuration = 10
        numInputRows = 3
        inputRowsPerSecond = 1.5
        processedRowsPerSecond = 2.5

        @property
        def json(self):
            return '{"already":"rendered"}'

    assert streaming_events_mod._progress_json(_Progress()) == '{"already":"rendered"}'

    class _CallableJson(_Progress):
        def json(self):
            raise RuntimeError("unavailable")

    parsed = json.loads(streaming_events_mod._progress_json(_CallableJson()))
    assert parsed["id"] == "query"
    assert parsed["batchId"] == 7


def test_batch_span_is_ended_when_attribute_emission_fails(monkeypatch):
    class _Span:
        ended = False

        def set_attribute(self, *_args, **_kwargs):
            raise RuntimeError("attribute failed")

        def end(self, **_kwargs):
            self.ended = True

    class _Tracer:
        def __init__(self):
            self.span = _Span()

        def start_span(self, *_args, **_kwargs):
            return self.span

    tracer = _Tracer()
    monkeypatch.setattr(streaming_events_mod, "_HAS_OTEL", True)

    streaming_events_mod._emit_batch_span(tracer, _progress_event().progress)

    assert tracer.span.ended is True


def test_offset_lag_parses_mapping_and_ignores_invalid_offsets():
    assert streaming_events_mod._compute_offset_lag(None, "{}") == []
    assert streaming_events_mod._parse_offset_json("[1, 2]") is None
    assert streaming_events_mod._parse_offset_json("{bad") is None
    assert streaming_events_mod._parse_offset_json(123) is None
    assert streaming_events_mod._parse_offset_json({"topic": [1, 2]}) == {}
    assert streaming_events_mod._parse_offset_json({"topic": {"0": "10", "bad": "x"}}) == {"topic": {0: 10}}
    assert streaming_events_mod._compute_offset_lag(
        {"topic": {"0": "10", "1": "20"}},
        {"topic": {"0": "7"}},
    ) == [("topic", 0, 3)]


def test_noop_streaming_instruments_accept_calls():
    logger = streaming_providers_mod._NoopLogger()
    meter = streaming_providers_mod._NoopMeter()

    assert logger.emit(body="ignored") is None
    assert meter.create_observable_gauge("gauge").set(1) is None
    assert meter.create_gauge("gauge").set(1) is None
    assert meter.create_counter("counter").add(1) is None
    assert meter.create_histogram("histogram").record(1) is None


def _progress_event():
    progress = SimpleNamespace(
        id="query-1",
        runId="run-1",
        name="orders",
        timestamp="2024-01-15T10:00:05Z",
        json='{"id":"query-1","runId":"run-1","batchId":3}',
        batchId=3,
        batchDuration=1200,
        inputRowsPerSecond=12.5,
        processedRowsPerSecond=11.0,
        numInputRows=15,
        durationMs={"addBatch": 600, "queryPlanning": 100},
        eventTime={"watermark": "2024-01-15T10:00:04Z"},
        sources=[
            SimpleNamespace(
                description="KafkaV2[Subscribe[orders]]",
                numInputRows=15,
                inputRowsPerSecond=12.5,
                startOffset='{"orders":{"0":10}}',
                endOffset='{"orders":{"0":15}}',
                latestOffset='{"orders":{"0":19}}',
            )
        ],
        sink=SimpleNamespace(description="MemorySink", numOutputRows=15),
        stateOperators=[
            SimpleNamespace(
                memoryUsedBytes=1024,
                numRowsTotal=20,
                numRowsUpdated=5,
                numRowsDroppedByWatermark=2,
            )
        ],
    )
    return SimpleNamespace(progress=progress)


def _install_listener(streaming_sdk, conf=None, *, emit_spans=False):
    spark = FakeSparkSession(conf=conf)
    streaming_mod.instrument_streaming(
        spark,
        config=_streaming_config(),
        create_tables=False,
        emit_spans=emit_spans,
    )
    assert len(spark.streams.listeners) == 1
    return spark, spark.streams.listeners[0]


def _finished_metrics(metric_reader):
    metric_data = metric_reader.get_metrics_data()
    metrics = {}
    for resource_metric in metric_data.resource_metrics:
        for scope_metric in resource_metric.scope_metrics:
            for metric in scope_metric.metrics:
                metrics[metric.name] = metric
    return metric_data, metrics


class TestInstrumentStreaming:
    @patch("pyspark_otel.config.OtelHandle._auto_validate")
    def test_validation_off_skips_setup_probe(self, mock_auto_validate, monkeypatch):
        spark = FakeSparkSession()
        _stub_streaming_exports(monkeypatch)

        streaming_mod.instrument_streaming(
            spark,
            config=_streaming_config(),
            create_tables=False,
            validation="off",
        )
        try:
            mock_auto_validate.assert_not_called()
        finally:
            streaming_mod.uninstrument_streaming(spark)

    @patch(
        "pyspark_otel.streaming.uninstrument_streaming",
        side_effect=AssertionError("public uninstrument_streaming should not be called during reinstrumentation"),
    )
    def test_reinstrument_replaces_listener_without_public_uninstrument(self, mock_uninstrument, streaming_sdk):
        spark = FakeSparkSession()

        streaming_mod.instrument_streaming(
            spark,
            config=_streaming_config(),
            create_tables=False,
        )
        first_listener = spark.streams.listeners[0]

        streaming_mod.instrument_streaming(
            spark,
            config=_streaming_config(),
            create_tables=False,
        )

        mock_uninstrument.assert_not_called()
        assert len(spark.streams.listeners) == 1
        assert spark.streams.listeners[0] is not first_listener

    @patch("pyspark_otel.config.OtelHandle._auto_validate", side_effect=RuntimeError("bad validation"))
    def test_validation_failure_rolls_back_listener_and_providers(
        self,
        mock_auto_validate,
        monkeypatch,
    ):
        spark = FakeSparkSession()
        unconfigure_calls = []
        _stub_streaming_exports(monkeypatch, unconfigure_calls)

        with pytest.raises(RuntimeError, match="bad validation"):
            streaming_mod.instrument_streaming(
                spark,
                config=_streaming_config(),
                create_tables=False,
                validation="raise",
            )

        assert spark.streams.listeners == []
        assert streaming_mod._listener is None
        assert "trace" in unconfigure_calls

    def test_listener_registration_failure_does_not_leave_global_listener(
        self,
        monkeypatch,
    ):
        spark = FakeSparkSession()
        spark.streams = FailingStreams()
        unconfigure_calls = []
        _stub_streaming_exports(monkeypatch, unconfigure_calls)

        with pytest.raises(RuntimeError, match="listener registration failed"):
            streaming_mod.instrument_streaming(
                spark,
                config=_streaming_config(),
                create_tables=False,
            )

        assert streaming_mod._listener is None
        assert "trace" in unconfigure_calls

    def test_listener_spark_rpcs_run_outside_listener_lock(self, monkeypatch):
        observations = []

        class _LockCheckingStreams:
            def __init__(self):
                self.listeners = []

            def addListener(self, listener):
                acquired = streaming_mod._listener_lock.acquire(blocking=False)
                if acquired:
                    streaming_mod._listener_lock.release()
                observations.append(("add", acquired))
                self.listeners.append(listener)

            def removeListener(self, listener):
                acquired = streaming_mod._listener_lock.acquire(blocking=False)
                if acquired:
                    streaming_mod._listener_lock.release()
                observations.append(("remove", acquired))
                self.listeners.remove(listener)

        monkeypatch.setattr(readstream_mod, "instrument_readstream_options", lambda *args, **kwargs: None)
        spark = FakeSparkSession(streams=_LockCheckingStreams())

        streaming_mod.register_streaming_listener(
            spark,
            emit_logs=False,
            emit_metrics=False,
            emit_spans=False,
        )
        streaming_mod.register_streaming_listener(
            spark,
            emit_logs=False,
            emit_metrics=False,
            emit_spans=False,
        )

        assert observations == [("add", True), ("remove", True), ("add", True)]

    def test_listener_registration_reuses_metrics_recorder_for_same_meter(self, monkeypatch):
        class _Instrument:
            def add(self, *_args, **_kwargs):
                return None

            def record(self, *_args, **_kwargs):
                return None

        class _Meter:
            def __init__(self):
                self.gauge_calls = 0
                self.histogram_kwargs = None

            def create_observable_gauge(self, *_args, **_kwargs):
                self.gauge_calls += 1

            def create_counter(self, *_args, **_kwargs):
                return _Instrument()

            def create_histogram(self, *_args, **kwargs):
                self.histogram_kwargs = kwargs
                return _Instrument()

        monkeypatch.setattr(readstream_mod, "instrument_readstream_options", lambda *args, **kwargs: None)
        spark = FakeSparkSession()
        meter = _Meter()

        first = streaming_mod.register_streaming_listener(
            spark,
            emit_logs=False,
            emit_metrics=True,
            emit_spans=False,
            meter=meter,
        )
        second = streaming_mod.register_streaming_listener(
            spark,
            emit_logs=False,
            emit_metrics=True,
            emit_spans=False,
            meter=meter,
        )

        assert first._metrics_recorder is second._metrics_recorder
        assert meter.gauge_calls == len(streaming_metrics_mod._STREAMING_GAUGE_SPECS)
        assert meter.histogram_kwargs["explicit_bucket_boundaries_advisory"][-1] == 1_200_000

    def test_stale_query_cleanup_preserves_active_stream(self, streaming_sdk):
        spark, listener = _install_listener(streaming_sdk)
        listener.onQueryStarted(_started_event())
        listener._query_timestamps["run-1"] -= 7200
        spark.streams.active = [SimpleNamespace(runId="run-1")]

        listener._cleanup_stale_queries(max_age_seconds=3600)

        assert "run-1" in listener._active_queries

    def test_query_progress_refreshes_timestamp_from_event_run_id(self, streaming_sdk):
        _, listener = _install_listener(streaming_sdk)
        listener.onQueryStarted(_started_event())
        old_timestamp = listener._query_timestamps["run-1"]

        listener.onQueryProgress(SimpleNamespace(run_id="run-1", progress=SimpleNamespace(id="query-1")))

        assert listener._query_timestamps["run-1"] >= old_timestamp

    def test_readstream_instrument_failure_logs_warning(self, monkeypatch, caplog):
        spark = FakeSparkSession()
        monkeypatch.setattr(
            readstream_mod,
            "instrument_readstream_options",
            lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("readstream failed")),
        )

        caplog.set_level("WARNING", logger="pyspark.otel.streaming")
        streaming_mod.register_streaming_listener(
            spark,
            emit_logs=False,
            emit_metrics=False,
            emit_spans=False,
        )

        assert "Failed to instrument readStream option capture" in caplog.text

    def test_emits_scala_parity_logs_with_resource_metadata(self, streaming_sdk):
        spark, listener = _install_listener(streaming_sdk)

        listener.onQueryStarted(_started_event())
        listener.onQueryProgress(_progress_event())
        listener.onQueryIdle(_idle_event())
        listener.onQueryTerminated(_terminated_event())
        streaming_sdk["logger_provider"].force_flush()

        records = streaming_sdk["log_exporter"].get_finished_logs()
        event_names = [record.log_record.event_name for record in records]
        assert event_names == [
            "streaming.query.started",
            "streaming.query.progress",
            "streaming.query.idle",
            "streaming.query.terminated",
        ]

        progress_record = records[1]
        progress_attrs = dict(progress_record.log_record.attributes)
        assert progress_record.log_record.body == '{"id":"query-1","runId":"run-1","batchId":3}'
        assert progress_attrs["spark.streaming.query.id"] == "query-1"
        assert progress_attrs["spark.streaming.query.run_id"] == "run-1"
        assert progress_attrs["spark.streaming.query.name"] == "orders"
        assert progress_attrs["spark.streaming.batch_id"] == 3
        assert progress_attrs["spark.streaming.duration.add_batch_ms"] == 600
        assert progress_attrs["spark.streaming.duration.query_planning_ms"] == 100
        assert "event.name" not in progress_attrs
        assert "spark.streaming.source.0.latest_offset" not in progress_attrs
        assert progress_record.resource.attributes["service.name"] == "streaming-test"
        assert progress_record.resource.attributes["spark.app.name"] == "streaming-app"
        assert progress_record.resource.attributes["databricks.workspace.id"] == "123456"

        terminated_record = records[3]
        terminated_attrs = dict(terminated_record.log_record.attributes)
        assert terminated_record.log_record.severity_text == "ERROR"
        assert terminated_attrs["spark.streaming.exception"] == "boom"
        assert terminated_attrs["spark.streaming.error_class"] == "STREAM_FAILED"

        streaming_mod.uninstrument_streaming(spark)
        assert spark.streams.listeners == []

    def test_records_scala_parity_metrics_with_resource_metadata(self, streaming_sdk):
        _, listener = _install_listener(streaming_sdk)

        listener.onQueryProgress(_progress_event())
        streaming_sdk["meter_provider"].force_flush()

        metric_data, metrics = _finished_metrics(streaming_sdk["metric_reader"])
        assert {
            "spark.streaming.input_rows_per_second",
            "spark.streaming.processed_rows_per_second",
            "spark.streaming.batch_duration",
            "spark.streaming.state.memory_used",
            "spark.streaming.state.rows_total",
            "spark.streaming.state.rows_updated",
            "spark.streaming.state.rows_dropped_by_watermark",
            "spark.streaming.watermark_delay",
            "spark.streaming.source.input_rows_per_second",
            "spark.streaming.source.input_rows",
            "spark.streaming.source.offset_lag",
            "spark.streaming.sink.output_rows",
        }.issubset(metrics)
        assert "spark.streaming.state.rows" not in metrics

        batch_duration_points = metrics["spark.streaming.batch_duration"].data.data_points
        assert batch_duration_points[0].sum == 1200
        assert batch_duration_points[0].count == 1
        lag_points = metrics["spark.streaming.source.offset_lag"].data.data_points
        assert lag_points[0].attributes["messaging.destination.name"] == "orders"
        assert lag_points[0].attributes["messaging.kafka.destination.partition"] == 0
        assert lag_points[0].value == 4.0

        resource_attrs = metric_data.resource_metrics[0].resource.attributes
        assert resource_attrs["service.name"] == "streaming-test"
        assert resource_attrs["spark.app.name"] == "streaming-app"
        assert resource_attrs["databricks.cluster.id"] == "cluster-123"

    def test_terminating_query_clears_cached_gauge_values(self, streaming_sdk):
        _, listener = _install_listener(streaming_sdk)

        listener.onQueryProgress(_progress_event())
        assert listener._metrics_recorder is not None
        assert listener._metrics_recorder._input_rows_per_second_values
        assert listener._metrics_recorder._source_input_rows_per_second_values

        streaming_sdk["meter_provider"].force_flush()
        _, metrics = _finished_metrics(streaming_sdk["metric_reader"])
        assert metrics["spark.streaming.input_rows_per_second"].data.data_points

        listener.onQueryTerminated(_terminated_event())
        for storage_name in (
            "_input_rows_per_second_values",
            "_processed_rows_per_second_values",
            "_state_memory_used_values",
            "_state_rows_total_values",
            "_watermark_delay_values",
            "_source_input_rows_per_second_values",
            "_source_offset_lag_values",
        ):
            assert not getattr(listener._metrics_recorder, storage_name)

        streaming_sdk["meter_provider"].force_flush()
        _, metrics = _finished_metrics(streaming_sdk["metric_reader"])
        for metric_name in (
            "spark.streaming.input_rows_per_second",
            "spark.streaming.processed_rows_per_second",
            "spark.streaming.state.memory_used",
            "spark.streaming.state.rows_total",
            "spark.streaming.watermark_delay",
            "spark.streaming.source.input_rows_per_second",
            "spark.streaming.source.offset_lag",
        ):
            metric = metrics.get(metric_name)
            if metric is None:
                continue
            for data_point in metric.data.data_points:
                assert data_point.attributes.get("spark.streaming.query.id") != "query-1"

    def test_terminating_query_clears_cached_observed_metric_values(self, streaming_sdk):
        _, listener = _install_listener(streaming_sdk)
        event = _progress_event()
        event.progress.observedMetrics = {
            "quality": {
                "freshness_ms": 42.0,
                "percentiles": [1.0, 2.0],
            }
        }

        listener.onQueryStarted(_started_event())
        listener.onQueryProgress(event)

        assert listener._metrics_recorder is not None
        observed_values = listener._metrics_recorder._observed_metric_values
        assert len(observed_values) == 3
        for _, attributes in observed_values.values():
            assert attributes["spark.streaming.query.id"] == "query-1"
            assert attributes["spark.streaming.query.run_id"] == "run-1"
            assert attributes["spark.streaming.query.name"] == "orders"

        listener.onQueryTerminated(_terminated_event())

        assert listener._metrics_recorder._observed_metric_values == {}

    def test_observed_metrics_accepts_row_like_values(self, streaming_sdk):
        _, listener = _install_listener(streaming_sdk)

        class _RowLike:
            def asDict(self):
                return {"freshness_ms": 42.0}

        event = _progress_event()
        event.progress.observedMetrics = {"quality": _RowLike()}

        listener.onQueryProgress(event)

        observed_values = listener._metrics_recorder._observed_metric_values
        assert len(observed_values) == 1
        assert next(iter(observed_values.values()))[0] == 42.0

    def test_observed_metrics_accepts_row_like_top_level_value(self, streaming_sdk):
        _, listener = _install_listener(streaming_sdk)

        class _ObservedMetricsRow:
            def asDict(self):
                return {"quality": {"freshness_ms": 42.0}}

        event = _progress_event()
        event.progress.observedMetrics = _ObservedMetricsRow()

        listener.onQueryProgress(event)

        observed_values = listener._metrics_recorder._observed_metric_values
        assert len(observed_values) == 1
        _, attrs = next(iter(observed_values.values()))
        assert attrs["spark.streaming.observed.name"] == "quality"
        assert attrs["spark.streaming.observed.key"] == "freshness_ms"

    def test_preserves_optional_batch_spans(self, streaming_sdk):
        _, listener = _install_listener(streaming_sdk, emit_spans=True)

        listener.onQueryProgress(_progress_event())
        streaming_sdk["tracer_provider"].force_flush()

        spans = streaming_sdk["span_exporter"].get_finished_spans()
        assert len(spans) == 1
        assert spans[0].name == "streaming.batch.orders"
        assert spans[0].attributes["spark.streaming.query.id"] == "query-1"
        assert spans[0].attributes["spark.streaming.batch_id"] == 3

    def test_error_span_uses_clean_query_name(self, streaming_sdk):
        _, listener = _install_listener(streaming_sdk, emit_spans=True)
        listener.onQueryStarted(
            SimpleNamespace(
                id="query-1",
                runId="run-1",
                name="catalog.schema.__materialization_mat_123abc_flow_1",
            )
        )

        listener.onQueryTerminated(_terminated_event())
        streaming_sdk["tracer_provider"].force_flush()

        spans = streaming_sdk["span_exporter"].get_finished_spans()
        assert spans[0].name == "streaming.query.terminated.catalog.schema.flow"


def test_parse_offset_json_ignores_scalar_json_offsets():
    assert streaming_events_mod._parse_offset_json("0") is None


def test_clean_query_name_is_public():
    raw = "catalog.schema.__materialization_mat_123abc_flow_1"
    assert streaming_mod.clean_query_name(raw) == "catalog.schema.flow"
    assert streaming_mod.clean_query_name("orders") == "orders"


def test_terminated_query_discard_uses_cleaned_name_when_unique():
    listener = streaming_mod._OtelStreamingListener(
        FakeSparkSession(),
        emit_logs=False,
        emit_spans=False,
        emit_metrics=False,
    )
    discarded = []
    listener._metrics_recorder = SimpleNamespace(discard_query=lambda **kwargs: discarded.append(kwargs))
    listener._active_queries = {
        "run-1": {"id": "query-1", "name": "catalog.schema.__materialization_mat_abc_flow_1"},
        "run-2": {"id": "query-2", "name": "orders"},
    }
    listener._query_timestamps = {"run-1": 1.0, "run-2": 1.0}

    listener.onQueryTerminated(SimpleNamespace(id="query-1", runId="run-1", exception=None))

    assert discarded == [
        {
            "query_id": "query-1",
            "run_id": "run-1",
            "query_name": "catalog.schema.__materialization_mat_abc_flow_1",
            "query_name_match_safe": True,
        }
    ]


def test_terminated_query_discard_skips_cleaned_name_when_an_active_query_collides():
    listener = streaming_mod._OtelStreamingListener(
        FakeSparkSession(),
        emit_logs=False,
        emit_spans=False,
        emit_metrics=False,
    )
    discarded = []
    listener._metrics_recorder = SimpleNamespace(discard_query=lambda **kwargs: discarded.append(kwargs))
    listener._active_queries = {
        "run-1": {"id": "query-1", "name": "catalog.schema.__materialization_mat_abc_flow_1"},
        "run-2": {"id": "query-2", "name": "catalog.schema.__materialization_mat_def_flow_2"},
    }
    listener._query_timestamps = {"run-1": 1.0, "run-2": 1.0}

    listener.onQueryTerminated(SimpleNamespace(id="query-1", runId="run-1", exception=None))

    assert discarded[0]["query_name_match_safe"] is False


class _FakeReadStreamLogger:
    def __init__(self):
        self.records = []

    def emit(self, **kwargs):
        self.records.append(kwargs)


class _FakeJReader:
    def __init__(self):
        self.options = {}
        self.source = None
        self.table_name = None

    def option(self, key, value):
        self.options[key] = value
        return self

    def format(self, source):
        self.source = source
        return self

    def table(self, table_name):
        self.table_name = table_name
        return object()


class _FakeJWrite:
    def option(self, _key, _value):
        return self

    def start(self, *_args):
        return object()


class _FakeWriteStream:
    def __init__(self, child):
        self._child = child


class _RuntimeSpark:
    def __init__(self, reader_factory, conf=None):
        self._reader_factory = reader_factory
        self.conf = conf or SimpleNamespace(get=lambda _key, default="": default)

    @property
    def readStream(self):
        return self._reader_factory()


class _RuntimeDataStreamReader:
    def __init__(self):
        self.options_seen = {}

    def format(self, _source):
        return self

    def option(self, key, value):
        self.options_seen[key] = value
        return self

    def options(self, **options):
        self.options_seen.update(options)
        return self

    def table(self, _table_name):
        return SimpleNamespace()

    def load(self, _path=None):
        return SimpleNamespace()

    def csv(self, _path):
        return SimpleNamespace()


def _classic_reader(df=None):
    pytest.importorskip("pyspark")
    from pyspark.sql.streaming.readwriter import DataStreamReader

    reader = object.__new__(DataStreamReader)
    reader._jreader = _FakeJReader()
    reader._spark = SimpleNamespace()
    reader._df = lambda _jdf: df or SimpleNamespace()
    return reader


def _classic_writer(df, query):
    pytest.importorskip("pyspark")
    from pyspark.sql.streaming.readwriter import DataStreamWriter

    writer = object.__new__(DataStreamWriter)
    writer._df = df
    writer._jwrite = _FakeJWrite()
    writer._spark = SimpleNamespace()
    writer._sq = lambda _jsq: query
    return writer


def _connect_reader(df=None):
    pytest.importorskip("pyspark.sql.connect.streaming.readwriter")
    from pyspark.sql.connect.streaming.readwriter import DataStreamReader

    reader = object.__new__(DataStreamReader)
    reader._format = None
    reader._options = {}
    reader._schema = None
    reader._source_name = None
    reader._df = lambda _plan: df or SimpleNamespace()
    return reader


def _emit_safe_reader_capture(reader, logger):
    result_df = (
        reader
        .format("delta")
        .option("skipChangeCommits", "true")
        .option("maxFilesPerTrigger", 10)
        .option("cloudFiles.clientSecret", "secret-value")
        .options(**{"cloudFiles.format": "json"})
        .table("catalog.schema.source_table")
    )

    assert len(logger.records) == 1
    attrs = logger.records[0]["attributes"]
    assert attrs["spark.read_stream.reader.table"] == "catalog.schema.source_table"
    assert attrs["spark.read_stream.reader.format"] == "delta"
    assert attrs["spark.read_stream.reader.option.skipChangeCommits"] == "true"
    assert attrs["spark.read_stream.reader.option.maxFilesPerTrigger"] == "10"
    assert attrs["spark.read_stream.reader.option.cloudFiles.format"] == "json"
    assert "spark.read_stream.reader.option.cloudFiles.clientSecret" not in attrs
    assert "secret-value" not in logger.records[0]["body"]
    return result_df, attrs


def _capture_readstream_source(reader, table="catalog.schema.source_table"):
    reader = reader.option("skipChangeCommits", "true").option("cloudFiles.clientSecret", "secret-value")
    return reader.option("maxFilesPerTrigger", 10).table(table)


def _progress_ref():
    return SimpleNamespace(id="query-1", runId="run-1")


def _assert_correlated_readstream_attrs(attrs):
    assert attrs["spark.streaming.source.0.reader.table"] == "catalog.schema.source_table"
    assert attrs["spark.streaming.source.0.reader.option.skipChangeCommits"] == "true"
    assert attrs["spark.streaming.source.0.reader.option.maxFilesPerTrigger"] == "10"
    assert "spark.streaming.source.0.reader.option.cloudFiles.clientSecret" not in attrs


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("cloudFiles.clientSecret", "[REDACTED]"),
        ("password", "[REDACTED]"),
        ("db_passwd", "[REDACTED]"),
        ("bearerToken", "[REDACTED]"),
        ("api-key", "[REDACTED]"),
        ("fs.azure.account.key.storage.dfs.core.windows.net", "[REDACTED]"),
        ("privateKey", "[REDACTED]"),
        ("temporary_credential", "[REDACTED]"),
        ("cloudFiles.format", "json"),
    ],
)
def test_readstream_option_redaction_key_patterns(key, expected):
    assert readstream_mod._safe_option_value(key, "json") == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (True, "true"),
        (False, "false"),
        (None, ""),
        (10, "10"),
        (0.25, "0.25"),
    ],
)
def test_readstream_option_value_normalization(value, expected):
    assert readstream_mod._safe_option_value("maxFilesPerTrigger", value) == expected


def test_readstream_option_url_value_sanitization():
    value = readstream_mod._safe_option_value(
        "cloudFiles.schemaLocation",
        "https://user:password@example.com/schema?sig=abc123&keep=true",
    )

    assert "[REDACTED]" in value
    assert "user:password" not in value
    assert "sig=abc123" not in value
    assert "keep=true" in value


def test_readstream_option_capture_overwrites_previous_option_value():
    logger = _FakeReadStreamLogger()
    spark = _RuntimeSpark(_RuntimeDataStreamReader)
    readstream_mod.instrument_readstream_options(otel_logger=logger, spark_session=spark)

    max_files_per_trigger = 7
    (
        spark.readStream.option("maxFilesPerTrigger", 1)
        .options(maxFilesPerTrigger=max_files_per_trigger)
        .table("catalog.schema.source_table")
    )

    attrs = logger.records[0]["attributes"]
    assert attrs["spark.read_stream.reader.option.maxFilesPerTrigger"] == "7"
    assert "max_files_per_trigger" not in logger.records[0]["body"]


def test_readstream_source_log_emit_failure_is_debug_logged(caplog):
    class _FailingLogger:
        def emit(self, **_kwargs):
            raise RuntimeError("emit failed")

    readstream_mod._state.otel_logger = _FailingLogger()

    caplog.set_level("DEBUG", logger="pyspark.otel.readstream")
    readstream_mod._emit_readstream_source_log({"method": "table", "table": "catalog.schema.orders"})

    assert "readStream source emit failed" in caplog.text


def test_readstream_state_uses_weak_side_tables_for_slot_objects():
    class _Reader:
        __slots__ = ("__weakref__",)

    class _Frame:
        __slots__ = ("__weakref__",)

    reader = _Reader()
    frame = _Frame()
    reader_ref = weakref.ref(reader)
    frame_ref = weakref.ref(frame)

    readstream_mod._reader_state(reader)["format"] = "cloudFiles"
    readstream_mod._attach_source_to_object(frame, {"method": "load", "format": "cloudFiles"})

    assert readstream_mod._reader_state(reader)["format"] == "cloudFiles"
    assert readstream_mod._sources_for_object(frame) == ({"method": "load", "format": "cloudFiles"},)

    del reader
    del frame
    gc.collect()

    assert reader_ref() is None
    assert frame_ref() is None
    assert len(readstream_mod._state.reader_states) == 0
    assert len(readstream_mod._state.object_sources) == 0


def test_readstream_option_capture_records_path_and_file_format_for_runtime_reader():
    logger = _FakeReadStreamLogger()
    spark = _RuntimeSpark(_RuntimeDataStreamReader)
    readstream_mod.instrument_readstream_options(
        otel_logger=logger,
        spark_session=spark,
    )

    spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").load(
        "/mnt/input"
    )
    spark.readStream.option("header", True).csv("/mnt/csv")

    load_attrs = logger.records[0]["attributes"]
    assert load_attrs["spark.read_stream.reader.method"] == "load"
    assert load_attrs["spark.read_stream.reader.path"] == "/mnt/input"
    assert load_attrs["spark.read_stream.reader.format"] == "cloudFiles"
    assert load_attrs["spark.read_stream.reader.option.cloudFiles.format"] == "json"

    csv_attrs = logger.records[1]["attributes"]
    assert csv_attrs["spark.read_stream.reader.method"] == "csv"
    assert csv_attrs["spark.read_stream.reader.path"] == "/mnt/csv"
    assert csv_attrs["spark.read_stream.reader.format"] == "csv"
    assert "spark.read_stream.reader.option.header" not in csv_attrs


def test_readstream_path_capture_can_be_disabled_by_spark_conf():
    class RuntimeConf:
        def get(self, key, default=""):
            if key == "spark.otel.telemetry.capture.paths":
                return "false"
            return default

    logger = _FakeReadStreamLogger()
    spark = _RuntimeSpark(_RuntimeDataStreamReader, conf=RuntimeConf())
    readstream_mod.instrument_readstream_options(
        otel_logger=logger,
        spark_session=spark,
    )

    spark.readStream.load("/mnt/raw/customer-data")

    attrs = logger.records[0]["attributes"]
    assert "spark.read_stream.reader.path" not in attrs
    assert "/mnt/raw/customer-data" not in logger.records[0]["body"]


def test_readstream_option_capture_reinstrument_updates_logger():
    spark = _RuntimeSpark(_RuntimeDataStreamReader)
    first_logger = _FakeReadStreamLogger()
    second_logger = _FakeReadStreamLogger()

    readstream_mod.instrument_readstream_options(
        otel_logger=first_logger,
        spark_session=spark,
    )
    readstream_mod.instrument_readstream_options(
        otel_logger=second_logger,
        spark_session=spark,
    )

    spark.readStream.option("skipChangeCommits", True).table(
        "catalog.schema.source_table"
    )

    assert first_logger.records == []
    assert len(second_logger.records) == 1


def test_readstream_option_capture_emits_safe_reader_log():
    logger = _FakeReadStreamLogger()
    readstream_mod.instrument_readstream_options(otel_logger=logger)

    df = SimpleNamespace()
    reader = _classic_reader(df)

    result_df, attrs = _emit_safe_reader_capture(reader, logger)
    assert result_df is df
    assert "event.name" not in attrs


def test_readstream_option_capture_correlates_direct_writer_to_progress_attrs():
    readstream_mod.instrument_readstream_options(otel_logger=_FakeReadStreamLogger())

    df = SimpleNamespace()
    reader = _classic_reader(df)
    _capture_readstream_source(reader)

    query = SimpleNamespace(id="query-1", runId="run-1", name="orders")
    writer = _classic_writer(df, query)

    assert writer.start() is query

    attrs = readstream_mod.readstream_attributes_for_progress(_progress_ref())
    _assert_correlated_readstream_attrs(attrs)


def test_readstream_option_capture_discards_progress_correlation_on_termination():
    readstream_mod.instrument_readstream_options(otel_logger=_FakeReadStreamLogger())

    df = SimpleNamespace()
    reader = _classic_reader(df)
    _capture_readstream_source(reader)

    query = SimpleNamespace(id="query-1", runId="run-1", name="orders")
    writer = _classic_writer(df, query)
    writer.start()

    assert readstream_mod.readstream_attributes_for_progress(_progress_ref())

    readstream_mod.discard_readstream_options_for_query(query_id="query-1", run_id="run-1")

    assert readstream_mod.readstream_attributes_for_progress(_progress_ref()) == {}


def test_connect_readstream_option_capture_emits_safe_reader_log():
    logger = _FakeReadStreamLogger()
    readstream_mod.instrument_readstream_options(otel_logger=logger)

    df = SimpleNamespace()
    reader = _connect_reader(df)

    result_df, _attrs = _emit_safe_reader_capture(reader, logger)
    assert result_df is df


def test_connect_readstream_option_capture_correlates_writer_plan_to_progress_attrs(monkeypatch):
    pytest.importorskip("pyspark.sql.connect.streaming.readwriter")
    from pyspark.sql.connect.streaming.readwriter import DataStreamWriter

    readstream_mod.instrument_readstream_options(otel_logger=_FakeReadStreamLogger())

    plan = SimpleNamespace()
    df = SimpleNamespace(_plan=plan)
    reader = _connect_reader(df)
    _capture_readstream_source(reader)

    query = SimpleNamespace(id="query-1", runId="run-1", name="orders")
    monkeypatch.setattr(DataStreamWriter, "_start_internal", lambda self, **kwargs: query)

    writer = object.__new__(DataStreamWriter)
    writer._write_stream = _FakeWriteStream(plan)

    assert writer.start() is query

    attrs = readstream_mod.readstream_attributes_for_progress(_progress_ref())
    _assert_correlated_readstream_attrs(attrs)


def test_readstream_option_capture_patches_runtime_reader_class():
    logger = _FakeReadStreamLogger()
    spark = _RuntimeSpark(_RuntimeDataStreamReader)
    readstream_mod.instrument_readstream_options(
        otel_logger=logger,
        spark_session=spark,
    )

    skip_change_commits = "true"
    max_files_per_trigger = 10
    spark.readStream.option("skipChangeCommits", skip_change_commits).option(
        "maxFilesPerTrigger",
        max_files_per_trigger,
    ).table(
        "catalog.schema.source_table"
    )

    assert len(logger.records) == 1
    attrs = logger.records[0]["attributes"]
    assert "event.name" not in attrs
    assert attrs["spark.read_stream.reader.table"] == "catalog.schema.source_table"
    assert attrs["spark.read_stream.reader.option.skipChangeCommits"] == "true"
    assert attrs["spark.read_stream.reader.option.maxFilesPerTrigger"] == "10"
