"""Optional Delta Lake Python API instrumentation."""

from __future__ import annotations

import functools
import importlib
import logging
import threading
from collections.abc import Callable
from typing import Any

from opentelemetry import trace
from opentelemetry.trace import SpanKind

from pyspark_otel._instrumentation_core import (
    call_with_instrumentation_context,
    resolve_tracer,
)
from pyspark_otel._patching import patch_method, restore_originals
from pyspark_otel.telemetry_policy import sanitize_telemetry_attributes

_logger = logging.getLogger("pyspark.otel.delta")

_PATCH_MARKER = "_pyspark_otel_delta_patched"
_BUILDER_OPERATION_ATTR = "_pyspark_otel_delta_operation"
_BUILDER_SESSION_ATTR = "_pyspark_otel_delta_spark_session"

_DELTA_TABLE_ACTIONS = {
    "delete": "delete",
    "update": "update",
    "vacuum": "vacuum",
    "history": "history",
    "detail": "detail",
    "convertToDelta": "convert_to_delta",
    "forPath": "for_path",
    "forName": "for_name",
    "isDeltaTable": "is_delta_table",
    "upgradeTableProtocol": "upgrade_table_protocol",
    "restoreToVersion": "restore_to_version",
    "restoreToTimestamp": "restore_to_timestamp",
}

_DELTA_TABLE_BUILDER_FACTORIES = {
    "merge": "merge",
    "optimize": "optimize",
    "create": "table.create",
    "createIfNotExists": "table.create_if_not_exists",
    "replace": "table.replace",
    "createOrReplace": "table.create_or_replace",
}

_DELTA_OPTIMIZE_ACTIONS = {
    "executeCompaction": "optimize.compaction",
    "executeZOrderBy": "optimize.zorder",
}


class _DeltaInstrumentationState:
    """Mutable Delta instrumentation state, encapsulated for testability."""

    __slots__ = ("lock", "instrumented", "originals", "create_spans", "tracer")

    def __init__(self):
        self.lock = threading.Lock()
        self.instrumented = False
        self.originals: list[tuple[type, str, object]] = []
        self.create_spans = True
        self.tracer = None

    def reset(self) -> None:
        restore_originals(self.originals)
        self.instrumented = False
        self.create_spans = True
        self.tracer = None


_state = _DeltaInstrumentationState()


def instrument_delta(*, create_spans: bool = True) -> bool:
    """Instrument Delta Lake's Python API when ``delta.tables`` is available."""
    try:
        delta_tables = importlib.import_module("delta.tables")
    except ImportError:
        _logger.debug("delta.tables not available; Delta Lake instrumentation skipped")
        return False

    with _state.lock:
        _state.create_spans = create_spans
        if _state.instrumented:
            return True

        _patch_delta_tables_module(delta_tables)
        _state.instrumented = True
        return True


def uninstrument_delta() -> None:
    """Restore methods patched by :func:`instrument_delta`."""
    with _state.lock:
        _state.reset()


def _patch_delta_tables_module(delta_tables) -> None:
    delta_table_cls = getattr(delta_tables, "DeltaTable", None)
    if isinstance(delta_table_cls, type):
        for method_name, operation in _DELTA_TABLE_ACTIONS.items():
            _patch_method(delta_table_cls, method_name, _make_action_wrapper(operation))
        for method_name, operation in _DELTA_TABLE_BUILDER_FACTORIES.items():
            _patch_method(delta_table_cls, method_name, _make_builder_factory_wrapper(operation))

    merge_builder_cls = getattr(delta_tables, "DeltaMergeBuilder", None)
    if isinstance(merge_builder_cls, type):
        _patch_method(merge_builder_cls, "execute", _make_builder_action_wrapper("merge"))

    table_builder_cls = getattr(delta_tables, "DeltaTableBuilder", None)
    if isinstance(table_builder_cls, type):
        _patch_method(table_builder_cls, "execute", _make_builder_action_wrapper("table.execute"))

    optimize_builder_cls = getattr(delta_tables, "DeltaOptimizeBuilder", None)
    if isinstance(optimize_builder_cls, type):
        for method_name, operation in _DELTA_OPTIMIZE_ACTIONS.items():
            _patch_method(optimize_builder_cls, method_name, _make_builder_action_wrapper(operation))


def _patch_method(
    target_cls: type,
    method_name: str,
    wrapper_factory: Callable[[Callable[..., Any]], Callable[..., Any]],
) -> None:
    patch_method(
        target_cls,
        method_name,
        wrapper_factory,
        marker=_PATCH_MARKER,
        originals=_state.originals,
        descriptor_aware=True,
    )


def _make_action_wrapper(operation: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def _factory(original: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(original)
        def _wrapped(*args, **kwargs):
            session = _session_from_call(args, kwargs)
            return _call_delta_with_context(
                session,
                lambda: original(*args, **kwargs),
                operation=operation,
                api_class=_api_class_name(args),
                api_method=getattr(original, "__name__", "unknown"),
            )

        return _wrapped

    return _factory


def _make_builder_factory_wrapper(operation: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def _factory(original: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(original)
        def _wrapped(*args, **kwargs):
            session = _session_from_call(args, kwargs)
            builder = original(*args, **kwargs)
            _annotate_builder(builder, operation, session)
            return builder

        return _wrapped

    return _factory


def _make_builder_action_wrapper(default_operation: str) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def _factory(original: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(original)
        def _wrapped(*args, **kwargs):
            builder = args[0] if args else None
            operation = _builder_execute_operation(builder, default_operation)
            session = getattr(builder, _BUILDER_SESSION_ATTR, None) or _session_from_call(args, kwargs)
            return _call_delta_with_context(
                session,
                lambda: original(*args, **kwargs),
                operation=operation,
                api_class=_api_class_name(args),
                api_method=getattr(original, "__name__", "unknown"),
            )

        return _wrapped

    return _factory


def _builder_execute_operation(builder, default_operation: str) -> str:
    builder_operation = getattr(builder, _BUILDER_OPERATION_ATTR, "")
    if builder_operation and default_operation in {"table.execute", "merge"}:
        return builder_operation
    return default_operation


def _annotate_builder(builder, operation: str, session) -> None:
    try:
        setattr(builder, _BUILDER_OPERATION_ATTR, operation)
        if session is not None:
            setattr(builder, _BUILDER_SESSION_ATTR, session)
    except Exception:
        pass


def _get_tracer():
    return resolve_tracer(
        "pyspark.otel.delta",
        cached_getter=lambda: _state.tracer,
        cached_setter=lambda tracer: setattr(_state, "tracer", tracer),
        tracer_provider_getter=trace.get_tracer_provider,
    )


def _span_attributes(operation: str, api_class: str, api_method: str, session) -> dict[str, Any]:
    return sanitize_telemetry_attributes(
        {
            "delta.operation": operation,
            "delta.api.class": api_class,
            "delta.api.method": api_method,
        },
        spark_session=session,
    )


def _call_delta_with_context(session, fn: Callable[[], Any], *, operation: str, api_class: str, api_method: str) -> Any:
    span_name = f"delta.{operation}"
    attrs = _span_attributes(operation, api_class, api_method, session)
    return call_with_instrumentation_context(
        session,
        fn,
        create_span=bool(_state.create_spans),
        tracer_getter=_get_tracer,
        instrumentation="pyspark_otel.delta",
        span_name=span_name,
        span_attrs=attrs,
        span_kind=SpanKind.CLIENT,
        hook_extra=attrs,
    )


def _session_from_call(args: tuple[Any, ...], kwargs: dict[str, Any]):
    for candidate in (*args, *kwargs.values()):
        session = _session_from_candidate(candidate)
        if session is not None:
            return session
    return None


def _session_from_candidate(candidate):
    if candidate is None:
        return None

    if _looks_like_session(candidate):
        return candidate

    for attr_name in ("_spark", "sparkSession", "spark_session"):
        try:
            session = getattr(candidate, attr_name, None)
        except Exception:
            session = None
        if _looks_like_session(session):
            return session

    try:
        df = getattr(candidate, "_df", None)
    except Exception:
        df = None
    if df is not None:
        return _session_from_candidate(df)

    return None


def _looks_like_session(candidate) -> bool:
    return candidate is not None and callable(getattr(candidate, "sql", None))


def _api_class_name(args: tuple[Any, ...]) -> str:
    if not args:
        return ""
    first = args[0]
    return first.__name__ if isinstance(first, type) else type(first).__name__
