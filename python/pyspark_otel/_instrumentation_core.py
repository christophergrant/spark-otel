from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import nullcontext
from typing import Any

from opentelemetry import trace

import pyspark_otel.context as context_mod
from pyspark_otel._otel_context import is_instrumentation_suppressed
from pyspark_otel._otel_scope import get_tracer as _schema_get_tracer
from pyspark_otel._otel_scope import get_tracer_from_provider
from pyspark_otel.error_taxonomy import set_span_error_attributes
from pyspark_otel.hooks import (
    SpanHookContext,
    apply_attribute_filter,
    run_span_hook,
    should_start_span,
)


def resolve_tracer(
    name: str,
    *,
    cached_getter: Callable[[], Any | None] | None = None,
    cached_setter: Callable[[Any], None] | None = None,
    lock: Any = None,
    tracer_provider_getter: Callable[[], Any] | None = None,
):
    """Resolve a tracer, preferring package-owned export providers."""
    def _cached_tracer():
        if cached_getter is None:
            return None
        return cached_getter()

    def _set_cached(tracer):
        if cached_setter is not None:
            cached_setter(tracer)
        return tracer

    def _provider_tracer():
        for factory in (
            lambda: _local_trace_export_tracer(name),
            lambda: _global_tracer(name, tracer_provider_getter=tracer_provider_getter),
        ):
            tracer = factory()
            if tracer is not None:
                return _set_cached(tracer)
        return None

    def _schema_tracer():
        tracer = _schema_get_tracer(name)
        return _set_cached(tracer)

    if lock is None:
        cached = _cached_tracer()
        if cached is not None:
            return cached
        tracer = _provider_tracer()
        if tracer is not None:
            return tracer
        return _schema_tracer()

    with lock:
        cached = _cached_tracer()
        if cached is not None:
            return cached
        tracer = _provider_tracer()
        if tracer is not None:
            return tracer
        return _schema_tracer()


def _local_trace_export_tracer(name: str):
    try:
        from pyspark_otel.trace_export import _current_tracer_provider

        provider = _current_tracer_provider()
        if provider is not None:
            return get_tracer_from_provider(provider, name)
    except Exception:
        pass
    return None


def _global_tracer(name: str, *, tracer_provider_getter: Callable[[], Any] | None = None):
    get_provider = tracer_provider_getter or trace.get_tracer_provider
    provider = get_provider()
    proxy_type = getattr(trace, "ProxyTracerProvider", None)
    if proxy_type is not None and isinstance(provider, proxy_type):
        return None
    get_tracer = getattr(provider, "get_tracer", None)
    if not callable(get_tracer):
        return None
    try:
        return get_tracer_from_provider(provider, name)
    except Exception:
        return None


def call_with_instrumentation_context(
    session,
    fn: Callable[[], Any],
    *,
    create_span: bool,
    tracer_getter: Callable[[], Any],
    instrumentation: str,
    span_name: str | None = None,
    span_attrs: Mapping[str, Any] | None = None,
    span_kind=None,
    operation: str | None = None,
    hook_extra: Mapping[str, Any] | None = None,
    result_hook: Callable[[Any, Any, SpanHookContext], None] | None = None,
    span_budgeter: Callable[[], bool] | None = None,
):
    """Run user code with Spark context propagation and optional span hooks."""
    if is_instrumentation_suppressed():
        return fn()

    hook_context = SpanHookContext(
        signal="traces",
        instrumentation=instrumentation,
        operation=operation or span_name or "spark.context",
        spark_session=session,
        extra=hook_extra,
    )
    filtered_attrs = apply_attribute_filter(span_attrs or {}, hook_context)
    should_create_span = (
        create_span
        and span_name
        and should_start_span(span_name, filtered_attrs, hook_context)
        and (span_budgeter is None or span_budgeter())
    )
    if should_create_span:
        span_kwargs = {"attributes": filtered_attrs}
        if span_kind is not None:
            span_kwargs["kind"] = span_kind
        ctx = tracer_getter().start_as_current_span(span_name, **span_kwargs)
    else:
        ctx = nullcontext()

    with ctx as span:
        run_span_hook(span, filtered_attrs, hook_context)
        injected = context_mod._inject_spark_context(session) if session is not None else None
        try:
            result = fn()
            if result_hook is not None:
                result_hook(result, span, hook_context)
            return result
        except Exception as exc:
            set_span_error_attributes(span, exc)
            raise
        finally:
            if injected is not None and session is not None:
                context_mod.clear_trace_context(session, injected)
