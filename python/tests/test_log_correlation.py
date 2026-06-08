from __future__ import annotations

import logging
from types import SimpleNamespace

import pyspark_otel.log_correlation as log_corr
from pyspark_otel.log_correlation import LogCorrelationFilter, current_trace_correlation_attributes


def test_current_trace_correlation_attributes_returns_active_span_ids(monkeypatch):
    context = SimpleNamespace(
        is_valid=True,
        trace_id=0x123,
        span_id=0x456,
        trace_flags=1,
    )
    monkeypatch.setattr(
        "opentelemetry.trace.get_current_span",
        lambda: SimpleNamespace(get_span_context=lambda: context),
    )

    assert current_trace_correlation_attributes() == {
        "otel.trace_id": "00000000000000000000000000000123",
        "otel.span_id": "0000000000000456",
        "otel.trace_sampled": True,
    }


def test_current_trace_correlation_attributes_handles_invalid_or_bad_context(monkeypatch):
    monkeypatch.setattr(
        "opentelemetry.trace.get_current_span",
        lambda: SimpleNamespace(get_span_context=lambda: SimpleNamespace(is_valid=False)),
    )
    assert current_trace_correlation_attributes() == {}

    monkeypatch.setattr(
        "opentelemetry.trace.get_current_span",
        lambda: SimpleNamespace(
            get_span_context=lambda: SimpleNamespace(
                is_valid=True,
                trace_id="bad",
                span_id="bad",
                trace_flags=object(),
            )
        ),
    )
    attrs = current_trace_correlation_attributes()
    assert attrs["otel.trace_id"] == ""
    assert attrs["otel.span_id"] == ""
    assert attrs["otel.trace_sampled"] is False


def test_log_correlation_filter_adds_trace_and_allowed_resource_attrs(monkeypatch):
    monkeypatch.setattr(
        log_corr,
        "current_trace_correlation_attributes",
        lambda: {"otel.trace_id": "trace", "otel.span_id": "span"},
    )
    record = logging.makeLogRecord({"msg": "hello"})
    log_filter = LogCorrelationFilter(
        resource_attrs={
            "databricks.workspace.id": "123",
            "secret": "ignored",
            "spark.app.name": "",
        }
    )

    assert log_filter.filter(record) is True
    assert getattr(record, "otel.trace_id") == "trace"
    assert getattr(record, "otel.span_id") == "span"
    assert getattr(record, "databricks.workspace.id") == "123"
    assert not hasattr(record, "secret")
