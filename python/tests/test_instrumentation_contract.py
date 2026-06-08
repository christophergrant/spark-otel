"""Contracts for OTel-style instrumentation behavior."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from opentelemetry import context as otel_context
from opentelemetry import trace

import pyspark_otel.auto as auto_mod
import pyspark_otel.connect as connect_mod
import pyspark_otel.delta as delta_mod
from pyspark_otel._otel_context import attach_suppressed_context
from pyspark_otel.hooks import configure_instrumentation_hooks, reset_instrumentation_hooks


@pytest.fixture(autouse=True)
def reset_instrumentation_state():
    auto_mod._state.reset()
    connect_mod._reset()
    delta_mod._state.reset()
    reset_instrumentation_hooks()
    yield
    auto_mod._state.reset()
    connect_mod._reset()
    delta_mod._state.reset()
    reset_instrumentation_hooks()


class _FakeSparkSession:
    def __init__(self):
        self._tags = set()

    def sql(self, query, *args, **kwargs):
        return f"result:{query}"

    def addTag(self, tag):
        self._tags.add(tag)

    def removeTag(self, tag):
        self._tags.discard(tag)

    def getTags(self):
        return list(self._tags)


class _FakeGrpcIter:
    def __init__(self, items):
        self._iter = iter(items)

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._iter)

    def trailing_metadata(self):
        return []

    def initial_metadata(self):
        return []


def _make_response(resp_type="result_complete"):
    resp = MagicMock()
    resp.operation_id = "op-1"
    resp.server_side_session_id = ""
    resp.WhichOneof.return_value = resp_type
    resp.HasField.return_value = False
    return resp


def _make_connect_request():
    req = MagicMock()
    req.session_id = "session-1"
    req.operation_id = "operation-1"
    req.client_type = "pyspark"
    return req


def test_suppressed_auto_instrumentation_skips_span_and_tag(monkeypatch, otel_env):
    monkeypatch.setattr(auto_mod, "_configure_providers", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda *_args, **_kwargs: None)

    spark = _FakeSparkSession()
    auto_mod.instrument(spark, create_spans=True)
    token = attach_suppressed_context()
    try:
        assert spark.sql("SELECT 1") == "result:SELECT 1"
    finally:
        otel_context.detach(token)

    assert spark._tags == set()
    assert otel_env.get_finished_spans() == []


def test_auto_span_filter_can_skip_span_without_skipping_user_call(monkeypatch, otel_env):
    monkeypatch.setattr(auto_mod, "_configure_providers", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda *_args, **_kwargs: None)

    spark = _FakeSparkSession()
    seen = []
    configure_instrumentation_hooks(
        span_filter=lambda name, attrs, context: seen.append((name, context.instrumentation)) or False,
    )
    auto_mod.instrument(spark, create_spans=True)

    assert spark.sql("SELECT 1") == "result:SELECT 1"

    assert seen == [("spark.sql", "pyspark_otel.auto")]
    assert otel_env.get_finished_spans() == []


def test_auto_attribute_filter_and_span_hook_are_best_effort(monkeypatch, otel_env):
    monkeypatch.setattr(auto_mod, "_configure_providers", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda *_args, **_kwargs: None)

    spark = _FakeSparkSession()

    def span_hook(span, attrs, context):
        span.set_attribute("hook.operation", context.operation)
        raise RuntimeError("hook bugs must not affect Spark calls")

    configure_instrumentation_hooks(
        attribute_filter=lambda key, _value, _context: key != "db.query.text",
        span_hook=span_hook,
    )
    auto_mod.instrument(spark, create_spans=True)

    assert spark.sql("SELECT secret FROM table") == "result:SELECT secret FROM table"

    span = next(s for s in otel_env.get_finished_spans() if s.name == "spark.sql")
    assert "db.query.text" not in span.attributes
    assert span.attributes["hook.operation"] == "spark.sql"


def test_suppressed_connect_interceptor_returns_raw_continuation(otel_env):
    tracer = trace.get_tracer("test")
    interceptor = connect_mod.ConnectInterceptor(tracer)
    details = SimpleNamespace(method="/Service/ExecutePlan")
    raw = _FakeGrpcIter([_make_response()])
    continuation = MagicMock(return_value=raw)

    token = attach_suppressed_context()
    try:
        result = interceptor.intercept_unary_stream(continuation, details, _make_connect_request())
    finally:
        otel_context.detach(token)

    assert result is raw
    assert len(list(result)) == 1
    assert otel_env.get_finished_spans() == []


def test_connect_hooks_filter_attributes_and_update_span(otel_env):
    tracer = trace.get_tracer("test")

    configure_instrumentation_hooks(
        attribute_filter=lambda key, _value, _context: key != "spark.connect.session_id",
        span_hook=lambda span, _attrs, context: span.set_attribute("hook.method", context.method),
    )
    interceptor = connect_mod.ConnectInterceptor(tracer)
    details = SimpleNamespace(method="/Service/ExecutePlan")
    result = interceptor.intercept_unary_stream(
        MagicMock(return_value=_FakeGrpcIter([_make_response()])),
        details,
        _make_connect_request(),
    )

    assert list(result)
    span = next(s for s in otel_env.get_finished_spans() if s.name == "spark.connect.ExecutePlan")
    assert "spark.connect.session_id" not in span.attributes
    assert span.attributes["spark.connect.operation_id"] == "op-1"
    assert span.attributes["hook.method"] == "/Service/ExecutePlan"
