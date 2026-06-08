"""OpenTelemetry provider selection helpers for streaming instrumentation."""

from __future__ import annotations

from typing import Any

from pyspark_otel._version import __version__

trace: Any = None
get_logger_provider: Any = None
get_meter_provider: Any = None

try:
    from opentelemetry import trace as _trace
    from opentelemetry._logs import get_logger_provider as _get_logger_provider
    from opentelemetry.metrics import get_meter_provider as _get_meter_provider

    trace = _trace
    get_logger_provider = _get_logger_provider
    get_meter_provider = _get_meter_provider
except ImportError:  # pragma: no cover - exercised in minimal environments
    pass

_streaming_tracer_provider = None
_streaming_meter_provider = None
_streaming_logger_provider = None

def _get_otel_instrument(
    *,
    local_accessor_name: str,
    global_factory,
    factory_name: str,
    instrument_name: str,
    fallback,
):
    provider = _get_local_provider(local_accessor_name)
    if provider is not None:
        try:
            from pyspark_otel._otel_scope import (
                get_logger_from_provider,
                get_meter_from_provider,
                get_tracer_from_provider,
            )

            if factory_name == "get_tracer":
                return get_tracer_from_provider(provider, instrument_name)
            if factory_name == "get_meter":
                return get_meter_from_provider(provider, instrument_name)
            if factory_name == "get_logger":
                return get_logger_from_provider(provider, instrument_name)
            return getattr(provider, factory_name)(instrument_name, __version__)
        except Exception:
            pass
    if global_factory is not None:
        return global_factory()
    return fallback


def _provider_changed_or_active(before, after, active):
    if after is None:
        return None
    if after is not before or after is active:
        return after
    return None


def _set_streaming_local_providers(*, tracer_provider=None, meter_provider=None, logger_provider=None):
    global _streaming_tracer_provider, _streaming_meter_provider, _streaming_logger_provider

    _streaming_tracer_provider = tracer_provider
    _streaming_meter_provider = meter_provider
    _streaming_logger_provider = logger_provider


def _get_local_provider(local_accessor_name: str):
    if local_accessor_name == "get_local_tracer_provider":
        return _streaming_tracer_provider
    if local_accessor_name == "get_local_meter_provider":
        return _streaming_meter_provider
    if local_accessor_name == "get_local_logger_provider":
        return _streaming_logger_provider
    return None


def _get_otel_logger():
    return _get_otel_instrument(
        local_accessor_name="get_local_logger_provider",
        global_factory=(
            lambda: _schema_logger_from_global_provider("pyspark.otel.streaming")
            if get_logger_provider is not None
            else None
        ),
        factory_name="get_logger",
        instrument_name="pyspark.otel.streaming",
        fallback=_NoopLogger(),
    )


def _get_otel_meter():
    return _get_otel_instrument(
        local_accessor_name="get_local_meter_provider",
        global_factory=(
            lambda: _schema_meter_from_global_provider("pyspark.otel.streaming")
            if get_meter_provider is not None
            else None
        ),
        factory_name="get_meter",
        instrument_name="pyspark.otel.streaming",
        fallback=_NoopMeter(),
    )


def _get_otel_tracer():
    return _get_otel_instrument(
        local_accessor_name="get_local_tracer_provider",
        global_factory=(
            lambda: _schema_tracer("pyspark.otel.streaming")
            if trace is not None
            else None
        ),
        factory_name="get_tracer",
        instrument_name="pyspark.otel.streaming",
        fallback=None,
    )


def _schema_logger_from_global_provider(name: str):
    from pyspark_otel._otel_scope import get_logger_from_provider

    return get_logger_from_provider(get_logger_provider(), name)


def _schema_meter_from_global_provider(name: str):
    from pyspark_otel._otel_scope import get_meter_from_provider

    return get_meter_from_provider(get_meter_provider(), name)


def _schema_tracer(name: str):
    from pyspark_otel._otel_scope import get_tracer

    return get_tracer(name)


class _NoopLogger:
    def emit(self, **_kwargs) -> None:
        return None


class _NoopInstrument:
    def set(self, *_args, **_kwargs) -> None:
        return None

    def add(self, *_args, **_kwargs) -> None:
        return None

    def record(self, *_args, **_kwargs) -> None:
        return None


class _NoopMeter:
    def create_observable_gauge(self, *_args, **_kwargs):
        return _NoopInstrument()

    def create_gauge(self, *_args, **_kwargs):
        return _NoopInstrument()

    def create_counter(self, *_args, **_kwargs):
        return _NoopInstrument()

    def create_histogram(self, *_args, **_kwargs):
        return _NoopInstrument()
