"""Adversarial coverage for instrumentation failure modes seen in peer agents."""

from __future__ import annotations

import logging
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from opentelemetry import trace

import pyspark_otel.auto as auto_mod
from pyspark_otel._export_auth import AuthHeaderProvider, acquire_oauth_token_with_expiry
from pyspark_otel.connect import ConnectInterceptor, _TracedResponseIterator
from pyspark_otel.hooks import InstrumentationHooks, SpanHookContext, apply_attribute_filter
from pyspark_otel.telemetry_policy import REDACTED_VALUE, sanitize_telemetry_attributes, sanitize_telemetry_value


@pytest.fixture(autouse=True)
def reset_auto_state():
    auto_mod._state.reset()
    yield
    auto_mod._state.reset()


class _MetadataIter:
    def __init__(self, items=()):
        self._items = iter(items)

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._items)

    def trailing_metadata(self):
        return [("x-databricks-request-id", "req-1")]

    def initial_metadata(self):
        return []


class _CountingSpan:
    def __init__(self):
        self.attributes = {}
        self.events = []
        self.statuses = []
        self.exceptions = []
        self.end_count = 0

    def set_attribute(self, key, value):
        self.attributes[key] = value

    def add_event(self, name, attributes=None):
        self.events.append((name, dict(attributes or {})))

    def set_status(self, *args):
        self.statuses.append(args)

    def record_exception(self, exc):
        self.exceptions.append(exc)

    def end(self):
        self.end_count += 1


def test_sanitize_structured_attributes_redacts_nested_secrets_and_returns_otel_safe_value():
    attrs = sanitize_telemetry_attributes(
        {
            "spark.plan.metadata": {
                "Authorization": "Bearer top-secret-token",
                "nodes": [
                    {
                        "name": "scan",
                        "clientSecret": "client-secret-value",
                        "source": "https://user:pw@example.com/path?sig=abc&branch=main",
                    }
                ],
            },
            "spark.plan.metrics": ("rows", 10, True, None),
            "spark.plan.bad_sequence": ["ok", {"api_key": "nested-secret"}],
        }
    )

    metadata = attrs["spark.plan.metadata"]
    assert isinstance(metadata, str)
    assert REDACTED_VALUE in metadata
    assert "top-secret-token" not in metadata
    assert "client-secret-value" not in metadata
    assert "user:pw" not in metadata
    assert "sig=abc" not in metadata
    assert "branch=main" in metadata

    assert attrs["spark.plan.metrics"] == ("rows", 10, True, None)
    assert isinstance(attrs["spark.plan.bad_sequence"], str)
    assert "nested-secret" not in attrs["spark.plan.bad_sequence"]


def test_attribute_filter_tolerates_user_mutating_attribute_mapping():
    attrs = {"a": 1, "b": 2}

    def predicate(key, _value, _context):
        attrs.pop("b", None)
        return key == "a"

    filtered = apply_attribute_filter(
        attrs,
        SpanHookContext(signal="traces", instrumentation="test", operation="op"),
        InstrumentationHooks(attribute_filter=predicate),
    )

    assert filtered == {"a": 1}


def test_sensitive_cookie_and_csrf_keys_are_redacted_without_treating_session_ids_as_secrets():
    attrs = sanitize_telemetry_attributes(
        {
            "http.request.header.cookie": "sessionid=abc123",
            "django.csrf_token": "csrf-secret",
            "spark.connect.session_id": "spark-session-123",
        }
    )

    assert attrs["http.request.header.cookie"] == REDACTED_VALUE
    assert attrs["django.csrf_token"] == REDACTED_VALUE
    assert attrs["spark.connect.session_id"] == "spark-session-123"


def test_url_sanitizer_redacts_session_cookie_and_csrf_query_params():
    sanitized = sanitize_telemetry_value(
        "spark.read_stream.reader.path",
        "https://example.com/raw?sessionid=abc123&csrftoken=csrf-secret&branch=main",
    )

    assert "sessionid=abc123" not in sanitized
    assert "csrftoken=csrf-secret" not in sanitized
    assert "sessionid=[REDACTED]" in sanitized
    assert "csrftoken=[REDACTED]" in sanitized
    assert "branch=main" in sanitized


def test_oauth_retry_logs_redact_endpoint_query_and_exception_secrets(monkeypatch, caplog):
    def failing_urlopen(*_args, **_kwargs):
        raise RuntimeError("client_secret=super-secret Authorization: Bearer bearer-secret")

    monkeypatch.setattr("urllib.request.urlopen", failing_urlopen)
    monkeypatch.setattr("time.sleep", lambda _seconds: None)

    caplog.set_level(logging.WARNING, logger="pyspark.otel.export_auth")

    token, expires_at = acquire_oauth_token_with_expiry(
        "https://workspace.example.com/api/2.0/otel?token=query-secret",
        "client-id",
        "super-secret",
    )

    assert token is None
    assert expires_at == 0
    rendered = "\n".join(record.getMessage() for record in caplog.records)
    assert "super-secret" not in rendered
    assert "bearer-secret" not in rendered
    assert "query-secret" not in rendered
    assert REDACTED_VALUE in rendered


def test_auth_header_provider_serializes_concurrent_oauth_refreshes():
    calls = 0
    calls_lock = threading.Lock()

    def fetch_token(*_args, **_kwargs):
        nonlocal calls
        with calls_lock:
            calls += 1
        return "oauth-token", 3600

    provider = AuthHeaderProvider(
        spark_session=None,
        endpoint="https://collector.example.com",
        mode="oauth",
        client_id="client-id",
        client_secret="client-secret",
        oauth_token_fetcher=fetch_token,
    )
    start = threading.Barrier(12)
    results = []
    errors = []

    def worker():
        try:
            start.wait(timeout=5)
            results.append(provider.headers()["Authorization"])
        except Exception as exc:  # pragma: no cover - assertion below reports details
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(12)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)

    assert errors == []
    assert results == ["Bearer oauth-token"] * 12
    assert calls == 1


def test_traced_response_iterator_finish_is_idempotent_after_repeated_stop_iteration():
    span = _CountingSpan()
    interceptor = ConnectInterceptor(tracer=None)
    traced = _TracedResponseIterator(_MetadataIter(), span, "ExecutePlan", interceptor)

    assert list(traced) == []
    with pytest.raises(StopIteration):
        next(traced)
    with pytest.raises(StopIteration):
        next(traced)

    assert span.end_count == 1
    assert span.attributes["spark.connect.response_count"] == 0
    assert interceptor.discovered_headers == {"x-databricks-request-id": "req-1"}


def test_traced_response_iterator_caps_metric_events_and_stringifies_bad_metric_values():
    span = _CountingSpan()
    interceptor = ConnectInterceptor(tracer=None)
    metrics = SimpleNamespace(
        metrics=[
            SimpleNamespace(
                name=f"node-{idx}",
                execution_metrics={f"metric-{idx}": SimpleNamespace(value={"bad": idx})},
            )
            for idx in range(250)
        ]
    )
    response = MagicMock()
    response.operation_id = "op-1"
    response.server_side_session_id = ""
    response.WhichOneof.return_value = "execution_progress"
    response.execution_progress.num_inflight_tasks = 3
    response.HasField.return_value = True
    response.metrics = metrics

    traced = _TracedResponseIterator(_MetadataIter([response]), span, "ExecutePlan", interceptor)

    assert list(traced) == [response]
    metric_events = [event for event in span.events if event[0] == "spark.connect.plan.metric"]
    assert len(metric_events) == 200
    assert span.attributes["spark.connect.plan.metric_events"] == 200
    assert isinstance(metric_events[0][1]["spark.plan.metric.value"], str)


def test_auto_sql_wrapper_clears_owned_trace_tag_when_sql_raises(monkeypatch, otel_env):
    class ExplodingSparkSession:
        def __init__(self):
            self._tags = set()

        def sql(self, _query, *args, **kwargs):
            raise RuntimeError("query failed")

        def addTag(self, tag):
            self._tags.add(tag)

        def removeTag(self, tag):
            self._tags.discard(tag)

        def getTags(self):
            return list(self._tags)

    monkeypatch.setattr(auto_mod, "_configure_providers", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda *_args, **_kwargs: None)

    spark = ExplodingSparkSession()
    auto_mod.instrument(spark, create_spans=False)
    tracer = trace.get_tracer("test")

    with tracer.start_as_current_span("parent"):
        with pytest.raises(RuntimeError, match="query failed"):
            spark.sql("SELECT 1")

    assert spark._tags == set()
