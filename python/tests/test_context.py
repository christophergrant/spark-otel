"""Tests for pyspark_otel.context — manual trace context propagation."""

from unittest.mock import MagicMock

import pytest
from opentelemetry import trace

import pyspark_otel.context as context_mod
from pyspark_otel._version import __version__
from pyspark_otel.context import clear_trace_context, inject_trace_context, traced_spark
from pyspark_otel.telemetry_schema import TELEMETRY_SCHEMA_URL


@pytest.fixture
def mock_spark():
    spark = MagicMock()
    spark._tags = set()
    spark.addTag = MagicMock(side_effect=lambda t: spark._tags.add(t))
    spark.removeTag = MagicMock(side_effect=lambda t: spark._tags.discard(t))
    spark.getTags = MagicMock(side_effect=lambda: list(spark._tags))
    return spark


class TestInjectTraceContext:
    def test_injects_tag_when_span_active(self, otel_env, mock_spark):
        tracer = trace.get_tracer("test")
        with tracer.start_as_current_span("parent"):
            tp = inject_trace_context(mock_spark)
            assert tp is not None
            assert tp.startswith("00-")
            mock_spark.addTag.assert_called_once()
            assert f"traceparent:{tp}" in mock_spark.addTag.call_args[0][0]

    def test_returns_none_when_no_span(self, otel_env, mock_spark):
        tp = inject_trace_context(mock_spark)
        assert tp is None
        mock_spark.addTag.assert_not_called()

    def test_injects_databricks_run_ids_into_tags_and_local_properties(self, otel_env, mock_spark, monkeypatch):
        local_properties = []

        def record_local_property(_spark, key, value):
            local_properties.append((key, value))

        monkeypatch.setattr(
            "pyspark_otel.context._detect_run_context",
            lambda _spark: {
                "databricks.job.run.id": "parent-run-123",
                "databricks.job.run.task.id": "task-run-456",
            },
        )
        monkeypatch.setattr("pyspark_otel.context._set_local_property", record_local_property)

        tracer = trace.get_tracer("test")
        with tracer.start_as_current_span("parent"):
            tp = inject_trace_context(mock_spark)

        assert tp is not None
        assert f"traceparent:{tp}" in mock_spark._tags
        assert "databricks.job.run.id:parent-run-123" in mock_spark._tags
        assert "databricks.job.run.task.id:task-run-456" in mock_spark._tags
        assert ("traceparent", tp) in local_properties
        assert ("databricks.job.run.id", "parent-run-123") in local_properties
        assert ("databricks.job.run.task.id", "task-run-456") in local_properties


class TestClearTraceContext:
    def test_clears_specific_traceparent(self, mock_spark):
        clear_trace_context(mock_spark, "00-abc-def-01")
        mock_spark.removeTag.assert_called_once_with("traceparent:00-abc-def-01")

    def test_clears_all_traceparent_tags(self, mock_spark):
        mock_spark._tags = {"traceparent:00-aaa-bbb-01", "other_tag"}
        clear_trace_context(mock_spark)
        assert "traceparent:00-aaa-bbb-01" not in mock_spark._tags


class TestTracedSpark:
    def test_prefers_connect_sdk_tracer_provider_when_available(self, monkeypatch):
        provider_tracer = MagicMock()
        tracer_provider = MagicMock()
        tracer_provider.get_tracer.return_value = provider_tracer
        fallback_tracer = MagicMock()
        get_tracer_mock = MagicMock(return_value=fallback_tracer)

        monkeypatch.setattr(
            "pyspark_otel.connect.get_local_tracer_provider",
            lambda: tracer_provider,
            raising=False,
        )
        monkeypatch.setattr("pyspark_otel.context._global_tracer", lambda _name: None)
        monkeypatch.setattr("pyspark_otel.context.trace.get_tracer", get_tracer_mock)

        assert context_mod._get_tracer() is provider_tracer
        tracer_provider.get_tracer.assert_called_once_with(
            "pyspark.otel",
            __version__,
            schema_url=TELEMETRY_SCHEMA_URL,
        )
        get_tracer_mock.assert_not_called()

    def test_prefers_global_tracer_provider_over_connect_sdk_provider(self, monkeypatch):
        global_tracer = MagicMock()
        global_provider = MagicMock()
        global_provider.get_tracer.return_value = global_tracer

        local_provider = MagicMock()
        local_provider.get_tracer.return_value = MagicMock()

        monkeypatch.setattr("pyspark_otel.context.trace.get_tracer_provider", lambda: global_provider)
        monkeypatch.setattr(
            "pyspark_otel.connect.get_local_tracer_provider",
            lambda: local_provider,
            raising=False,
        )

        assert context_mod._get_tracer() is global_tracer
        global_provider.get_tracer.assert_called_once_with(
            "pyspark.otel",
            __version__,
            schema_url=TELEMETRY_SCHEMA_URL,
        )
        local_provider.get_tracer.assert_not_called()

    def test_creates_span_and_propagates(self, otel_env, mock_spark):
        with traced_spark(mock_spark, "test.operation") as span:
            assert span is not None
            traceparent_tag = mock_spark.addTag.call_args.args[0]
            assert traceparent_tag.startswith("traceparent:00-")
            assert traceparent_tag in mock_spark._tags
            assert traceparent_tag.split("-")[1] == f"{span.context.trace_id:032x}"
        mock_spark.removeTag.assert_called_once_with(traceparent_tag)
        assert traceparent_tag not in mock_spark._tags
        spans = otel_env.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].name == "test.operation"

    def test_clears_tag_on_exception(self, otel_env, mock_spark):
        with pytest.raises(ValueError):
            with traced_spark(mock_spark, "failing"):
                raise ValueError("boom")
        mock_spark.removeTag.assert_called()

    def test_traceparent_format(self, otel_env, mock_spark):
        tracer = trace.get_tracer("test")
        with tracer.start_as_current_span("outer"):
            with traced_spark(mock_spark, "inner"):
                tag_arg = mock_spark.addTag.call_args[0][0]
                tp = tag_arg.replace("traceparent:", "")
                parts = tp.split("-")
                assert len(parts) == 4
                assert parts[0] == "00"
                assert len(parts[1]) == 32
                assert len(parts[2]) == 16
                assert parts[3] == "01"
