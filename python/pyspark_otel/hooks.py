"""Hook and filter APIs for pyspark-otel instrumentation."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger("pyspark.otel.hooks")

SpanFilter = Callable[[str, Mapping[str, Any], "SpanHookContext"], bool]
SpanHook = Callable[[Any, Mapping[str, Any], "SpanHookContext"], None]
AttributeFilter = Callable[[str, Any, "SpanHookContext"], bool]


@dataclass(frozen=True)
class SpanHookContext:
    """Context passed to instrumentation hook callbacks."""

    signal: str
    instrumentation: str
    operation: str
    spark_session: Any = None
    request: Any = None
    method: str = ""
    extra: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class InstrumentationHooks:
    """Optional callbacks used to filter and customize generated telemetry."""

    span_filter: SpanFilter | None = None
    span_hook: SpanHook | None = None
    attribute_filter: AttributeFilter | None = None


_lock = threading.Lock()
_hooks = InstrumentationHooks()


def configure_instrumentation_hooks(
    hooks: InstrumentationHooks | None = None,
    *,
    span_filter: SpanFilter | None = None,
    span_hook: SpanHook | None = None,
    attribute_filter: AttributeFilter | None = None,
) -> InstrumentationHooks:
    """Set process-wide hooks used by future instrumentation calls."""
    global _hooks

    configured = hooks or InstrumentationHooks(
        span_filter=span_filter,
        span_hook=span_hook,
        attribute_filter=attribute_filter,
    )
    with _lock:
        _hooks = configured
    return configured


def reset_instrumentation_hooks() -> None:
    """Clear process-wide instrumentation hooks."""
    configure_instrumentation_hooks(InstrumentationHooks())


def get_instrumentation_hooks() -> InstrumentationHooks:
    """Return the currently configured process-wide hooks."""
    with _lock:
        return _hooks


def apply_attribute_filter(
    attrs: Mapping[str, Any] | None,
    context: SpanHookContext,
    hooks: InstrumentationHooks | None = None,
) -> dict[str, Any]:
    """Return attributes allowed by the configured attribute filter."""
    resolved_hooks = hooks or get_instrumentation_hooks()
    predicate = resolved_hooks.attribute_filter
    if not attrs:
        return {}
    if predicate is None:
        return dict(attrs)

    filtered: dict[str, Any] = {}
    for key, value in list(attrs.items()):
        try:
            if predicate(str(key), value, context):
                filtered[str(key)] = value
        except Exception as exc:
            logger.debug("Instrumentation attribute filter failed for %s: %s", key, exc)
    return filtered


def should_start_span(
    name: str,
    attrs: Mapping[str, Any] | None,
    context: SpanHookContext,
    hooks: InstrumentationHooks | None = None,
) -> bool:
    """Return whether instrumentation should create a span."""
    resolved_hooks = hooks or get_instrumentation_hooks()
    predicate = resolved_hooks.span_filter
    if predicate is None:
        return True
    try:
        return bool(predicate(name, attrs or {}, context))
    except Exception as exc:
        logger.debug("Instrumentation span filter failed for %s: %s", name, exc)
        return True


def run_span_hook(
    span,
    attrs: Mapping[str, Any] | None,
    context: SpanHookContext,
    hooks: InstrumentationHooks | None = None,
) -> None:
    """Invoke the configured span hook without letting it affect user code."""
    if span is None:
        return
    resolved_hooks = hooks or get_instrumentation_hooks()
    callback = resolved_hooks.span_hook
    if callback is None:
        return
    try:
        callback(span, attrs or {}, context)
    except Exception as exc:
        logger.debug("Instrumentation span hook failed for %s: %s", context.operation, exc)
