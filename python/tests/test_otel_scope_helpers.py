from __future__ import annotations

from types import SimpleNamespace

from opentelemetry import context as otel_context

import pyspark_otel._otel_context as _otel_context
import pyspark_otel._otel_scope as _otel_scope


def test_instrumentation_suppression_reads_supported_otel_keys():
    key = getattr(otel_context, "_SUPPRESS_INSTRUMENTATION_KEY")
    token = otel_context.attach(otel_context.set_value(key, True))
    try:
        assert _otel_context.is_instrumentation_suppressed() is True
    finally:
        otel_context.detach(token)


def test_attach_suppressed_context_sets_otel_value():
    token = _otel_context.attach_suppressed_context()
    try:
        assert _otel_context.is_instrumentation_suppressed() is True
    finally:
        otel_context.detach(token)


def test_attach_suppressed_context_noops_when_private_key_is_absent(monkeypatch):
    monkeypatch.delattr(otel_context, "_SUPPRESS_INSTRUMENTATION_KEY", raising=False)

    assert _otel_context.attach_suppressed_context() is None


def test_otel_scope_provider_helpers_pass_through():
    provider = SimpleNamespace(
        get_tracer=lambda name, version, **kwargs: ("tracer", name, version, kwargs),
        get_meter=lambda name, version, **kwargs: ("meter", name, version, kwargs),
        get_logger=lambda name, version, **kwargs: ("logger", name, version, kwargs),
    )

    assert _otel_scope.get_tracer_from_provider(provider, "name")[0] == "tracer"
    assert _otel_scope.get_meter_from_provider(provider, "name")[0] == "meter"
    assert _otel_scope.get_logger_from_provider(provider, "name")[0] == "logger"
