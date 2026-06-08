"""Tests for pyspark_otel.udf — executor-side trace context helpers."""

import sys
from unittest.mock import MagicMock, patch

import pytest

import pyspark_otel.udf as udf_mod
from pyspark_otel._udf_sampling import _resolve_max_spans_per_task, _resolve_sample_rate
from pyspark_otel.udf import get_udf_trace_context, trace_headers

_WORKER_EXPORT_ENV_KEYS = (
    "PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "PYSPARK_OTEL_DATABRICKS_DESTINATION",
    "PYSPARK_OTEL_DATABRICKS_TRACES_TABLE",
    "PYSPARK_OTEL_SERVICE_NAME",
    "OTEL_SERVICE_NAME",
    "PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL",
    "OTEL_EXPORTER_OTLP_PROTOCOL",
    "PYSPARK_OTEL_AUTH_MODE",
    "PYSPARK_OTEL_AUTH_TOKEN",
    "PYSPARK_OTEL_AUTH_CLIENT_ID",
    "PYSPARK_OTEL_AUTH_CLIENT_SECRET",
    "PYSPARK_OTEL_AUTH_TOKEN_URL",
    "PYSPARK_OTEL_AUTH_SCOPES",
)


def _clear_worker_export_env(monkeypatch):
    for key in _WORKER_EXPORT_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


@pytest.fixture
def task_context_holder(monkeypatch):
    holder = {"tc": None}
    fake_pyspark = MagicMock()

    class TaskContextProxy:
        @staticmethod
        def get():
            return holder["tc"]

    fake_pyspark.TaskContext = TaskContextProxy
    monkeypatch.setitem(sys.modules, "pyspark", fake_pyspark)
    return holder


class TestGetUdfTraceContext:
    def test_returns_none_without_task_context(self, task_context_holder):
        task_context_holder["tc"] = None
        result = get_udf_trace_context()
        assert result is None

    def test_parses_direct_property(self, task_context_holder):
        tc = MagicMock()
        tc.getLocalProperty.side_effect = lambda k: {
            "traceparent": "00-aabb-ccdd-01",
        }.get(k)
        task_context_holder["tc"] = tc
        result = get_udf_trace_context()
        assert result == "00-aabb-ccdd-01"

    def test_parses_from_job_tags(self, task_context_holder):
        tc = MagicMock()
        tc.getLocalProperty.side_effect = lambda k: {
            "traceparent": None,
            "spark.job.tags": "some_other_tag,SparkConnect_Tag_traceparent:00-1111-2222-01,yet_another",
        }.get(k)
        task_context_holder["tc"] = tc
        result = get_udf_trace_context()
        assert result == "00-1111-2222-01"

    def test_returns_none_when_no_traceparent_in_tags(self, task_context_holder):
        tc = MagicMock()
        tc.getLocalProperty.side_effect = lambda k: {
            "traceparent": None,
            "spark.job.tags": "unrelated_tag_1,unrelated_tag_2",
        }.get(k)
        task_context_holder["tc"] = tc
        result = get_udf_trace_context()
        assert result is None

    def test_handles_wrapped_connect_tag(self, task_context_holder):
        tc = MagicMock()
        tc.getLocalProperty.side_effect = lambda k: {
            "traceparent": None,
            "spark.job.tags": "SparkConnect_SessionTag_User_u1_Session_s1_Tag_traceparent:00-aaaa-bbbb-01",
        }.get(k)
        task_context_holder["tc"] = tc
        result = get_udf_trace_context()
        assert result == "00-aaaa-bbbb-01"

    def test_ignores_traceparent_substrings_in_unrelated_tags(self, task_context_holder):
        tc = MagicMock()
        tc.getLocalProperty.side_effect = lambda k: {
            "traceparent": None,
            "spark.job.tags": (
                "mytraceparent:bad,route:tracestate:bad,"
                "custom_Tag_traceparent:bad,traceparent:00-good-parent-01"
            ),
        }.get(k)
        task_context_holder["tc"] = tc

        assert get_udf_trace_context() == "00-good-parent-01"


class TestTraceHeaders:
    def test_returns_empty_without_context(self, task_context_holder):
        task_context_holder["tc"] = None
        result = trace_headers()
        assert result == {}

    def test_returns_headers_with_context(self):
        with patch("pyspark_otel.udf._task_context") as task_context:
            tc = MagicMock()
            tc.getLocalProperty.side_effect = lambda k: {
                "traceparent": "00-aabb-ccdd-01",
            }.get(k)
            task_context.return_value = tc

            result = trace_headers()

        assert result == {"traceparent": "00-aabb-ccdd-01"}


class TestUdfSamplingDefaults:
    def test_scalar_udf_default_sample_rate_is_low(self, monkeypatch):
        monkeypatch.delenv("PYSPARK_OTEL_UDF_TRACE_SAMPLE_RATE", raising=False)

        assert _resolve_sample_rate(None, None, "scalar") == 0.01

    def test_batch_udf_default_sample_rate_remains_full(self, monkeypatch):
        monkeypatch.delenv("PYSPARK_OTEL_UDF_TRACE_SAMPLE_RATE", raising=False)

        assert _resolve_sample_rate(None, None, "pandas") == 1.0

    def test_configured_sample_rate_applies_to_all_udf_types(self, monkeypatch):
        monkeypatch.setenv("PYSPARK_OTEL_UDF_TRACE_SAMPLE_RATE", "0.25")

        assert _resolve_sample_rate(None, None, "scalar") == 0.25
        assert _resolve_sample_rate(None, None, "mapInPandas") == 0.25

    def test_explicit_zero_max_spans_per_task_disables_udf_spans(self):
        assert _resolve_max_spans_per_task(None, 0) == 0


class TestUdfWorkerExportBootstrap:
    def test_worker_trace_export_settings_derive_databricks_defaults(self, monkeypatch):
        _clear_worker_export_env(monkeypatch)
        monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com/")
        monkeypatch.setenv("PYSPARK_OTEL_DATABRICKS_DESTINATION", "main.otel")
        monkeypatch.setenv("PYSPARK_OTEL_SERVICE_NAME", "classic-worker")
        monkeypatch.setenv("PYSPARK_OTEL_AUTH_MODE", "native")

        endpoint, traces_table, service_name, protocol, auth_flag, *_ = udf_mod._worker_trace_export_settings(None)

        assert endpoint == "https://workspace.example.com/api/2.0/otel"
        assert traces_table == "main.otel.otel_spans"
        assert service_name == "classic-worker"
        assert protocol == "http/protobuf"
        assert auth_flag == "native"

    def test_worker_trace_export_settings_prefers_explicit_table(self, monkeypatch):
        _clear_worker_export_env(monkeypatch)
        monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector.example.com/api/2.0/otel")
        monkeypatch.setenv("PYSPARK_OTEL_DATABRICKS_DESTINATION", "ignored.schema")
        monkeypatch.setenv("PYSPARK_OTEL_DATABRICKS_TRACES_TABLE", "main.custom.worker_spans")
        monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")

        endpoint, traces_table, service_name, protocol, *_ = udf_mod._worker_trace_export_settings(None)

        assert endpoint == "https://collector.example.com/api/2.0/otel"
        assert traces_table == "main.custom.worker_spans"
        assert service_name == "spark-udf"
        assert protocol == "grpc"

    def test_ensure_worker_trace_export_configures_local_provider(self, monkeypatch):
        _clear_worker_export_env(monkeypatch)
        calls = []

        def fake_configure_trace_export(_spark_session, *, config, create_tables, validation):
            calls.append((config, create_tables, validation))

        monkeypatch.setenv("DATABRICKS_HOST", "workspace.example.com")
        monkeypatch.setenv("PYSPARK_OTEL_DATABRICKS_DESTINATION", "main.otel")
        monkeypatch.setenv("PYSPARK_OTEL_SERVICE_NAME", "classic-worker")
        monkeypatch.setenv("PYSPARK_OTEL_AUTH_MODE", "native")
        monkeypatch.setattr("pyspark_otel.trace_export._current_tracer_provider", lambda: None)
        monkeypatch.setattr("pyspark_otel.trace_export.configure_trace_export", fake_configure_trace_export)
        monkeypatch.setattr(udf_mod, "_WORKER_EXPORT_CONFIG_KEY", None)
        monkeypatch.setattr(udf_mod, "_WORKER_EXPORT_UNAVAILABLE_KEY", None)

        udf_mod._ensure_worker_trace_export(None)

        assert len(calls) == 1
        config, create_tables, validation = calls[0]
        assert config.endpoint == "https://workspace.example.com/api/2.0/otel"
        assert config.tables.traces == "main.otel.otel_spans"
        assert config.service_name == "classic-worker"
        assert config.auth.mode == "native"
        assert create_tables is False
        assert validation == "off"

    def test_ensure_worker_trace_export_prefers_oauth_env_over_missing_native_token(self, monkeypatch):
        _clear_worker_export_env(monkeypatch)
        calls = []

        def fake_configure_trace_export(_spark_session, *, config, create_tables, validation):
            calls.append(config)

        monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT", "https://workspace.example.com/api/2.0/otel")
        monkeypatch.setenv("PYSPARK_OTEL_DATABRICKS_DESTINATION", "main.otel")
        monkeypatch.setenv("PYSPARK_OTEL_AUTH_MODE", "native")
        monkeypatch.setenv("PYSPARK_OTEL_AUTH_CLIENT_ID", "client-id")
        monkeypatch.setenv("PYSPARK_OTEL_AUTH_CLIENT_SECRET", "client-secret")
        monkeypatch.setattr("pyspark_otel.trace_export._current_tracer_provider", lambda: None)
        monkeypatch.setattr("pyspark_otel.trace_export.configure_trace_export", fake_configure_trace_export)
        monkeypatch.setattr(udf_mod, "_WORKER_EXPORT_CONFIG_KEY", None)
        monkeypatch.setattr(udf_mod, "_WORKER_EXPORT_UNAVAILABLE_KEY", None)

        udf_mod._ensure_worker_trace_export(None)

        assert len(calls) == 1
        assert calls[0].auth.mode == "oauth"
        assert calls[0].auth.client_id == "client-id"
        assert calls[0].auth.client_secret == "client-secret"

    def test_worker_tracer_prefers_local_provider(self, monkeypatch):
        provider = MagicMock()
        tracer = object()
        provider.get_tracer.return_value = tracer
        monkeypatch.setattr("pyspark_otel.trace_export._current_tracer_provider", lambda: provider)

        assert udf_mod._worker_tracer() is tracer
