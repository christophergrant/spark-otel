"""Stable error classification for telemetry attributes."""

from __future__ import annotations

from typing import Any


def classify_exception(exc: BaseException | None) -> dict[str, Any]:
    """Return low-cardinality error attributes for *exc*."""
    if exc is None:
        return {}

    error_type = _error_type(exc)
    code = _error_code(exc)
    sql_state = _sql_state(exc)
    grpc_code = _grpc_status_code(exc)
    haystack = " ".join(
        part
        for part in (
            error_type,
            str(code or ""),
            str(sql_state or ""),
            str(grpc_code or ""),
            str(exc),
        )
        if part
    ).lower()

    category, phase, owner, retryable = _classify(haystack, error_type, code, grpc_code)
    attrs: dict[str, Any] = {
        "error.type": error_type,
        "error.category": category,
        "error.phase": phase,
        "error.owner": owner,
        "error.retryable": retryable,
    }
    if code:
        attrs["error.code"] = str(code)
    if sql_state:
        attrs["error.sql_state"] = str(sql_state)
    if grpc_code:
        attrs["error.grpc_status_code"] = str(grpc_code)
    return attrs


def set_span_error_attributes(span, exc: BaseException | None) -> dict[str, Any]:
    """Attach classified error attributes to *span* without affecting user code."""
    attrs = classify_exception(exc)
    if not attrs or span is None:
        return attrs
    try:
        set_attributes = getattr(span, "set_attributes", None)
        if callable(set_attributes):
            set_attributes(attrs)
        else:
            for key, value in attrs.items():
                span.set_attribute(key, value)
    except Exception:
        pass
    return attrs


def _classify(
    haystack: str,
    error_type: str,
    code: Any,
    grpc_code: str,
) -> tuple[str, str, str, bool]:
    if _has_any(haystack, "unauthenticated", "unauthorized", "invalid token", "expired token", "oauth"):
        return "auth", "auth", "user", False
    if _has_any(haystack, "permission", "forbidden", "access denied", "not authorized"):
        return "permission", "authz", "user", False
    if _has_any(haystack, "deadline_exceeded", "timeout", "timed out"):
        return "timeout", "execution", "platform", True
    if _has_any(haystack, "resource_exhausted", "too many requests", "throttle", "rate limit"):
        return "throttle", "execution", "platform", True
    if _has_any(haystack, "unavailable", "connection", "dns", "network", "temporarily unavailable"):
        return "network", "execution", "platform", True
    if _has_any(error_type.lower(), "analysisexception", "parseexception") or _has_any(
        haystack,
        "table_or_view_not_found",
        "unresolved",
        "syntax error",
    ):
        return "spark_analysis", "planning", "user", False
    if _has_any(haystack, "datasource", "data source", "filenotfound", "path does not exist"):
        return "data_source", "execution", "user", False
    if _has_any(haystack, "pickle", "serialization", "serializable", "deserialize"):
        return "serialization", "execution", "user", False
    if _has_any(error_type.lower(), "pythonexception", "userdefinedfunction"):
        return "user_code", "execution", "user", False
    if _has_any(error_type.lower(), "opentelemetry", "otlp") or _has_any(haystack, "exporter", "export failed"):
        return "otel_export", "export", "platform", True
    if "pyspark_otel" in error_type:
        return "instrumentation_internal", "instrumentation", "instrumentation", False
    if _has_any(error_type.lower(), "spark", "py4j"):
        return "spark_runtime", "execution", "platform", False
    if code:
        return "unknown", "unknown", "unknown", False
    if grpc_code:
        return "unknown", "execution", "platform", False
    return "unknown", "unknown", "unknown", False


def _error_type(exc: BaseException) -> str:
    cls = exc.__class__
    module = getattr(cls, "__module__", "") or ""
    qualname = getattr(cls, "__qualname__", getattr(cls, "__name__", type(exc).__name__))
    return f"{module}.{qualname}" if module and module != "builtins" else str(qualname)


def _error_code(exc: BaseException) -> Any:
    for name in ("getErrorClass", "getCondition"):
        getter = getattr(exc, name, None)
        if callable(getter):
            try:
                value = getter()
            except Exception:
                value = None
            if value:
                return value
    for name in ("errorClass", "_errorClass", "error_class", "errno", "code"):
        value = getattr(exc, name, None)
        if callable(value):
            continue
        if value:
            return value
    return ""


def _sql_state(exc: BaseException) -> Any:
    getter = getattr(exc, "getSqlState", None)
    if callable(getter):
        try:
            value = getter()
        except Exception:
            value = None
        if value:
            return value
    for name in ("sqlState", "sql_state", "_sql_state"):
        value = getattr(exc, name, None)
        if value:
            return value
    return ""


def _grpc_status_code(exc: BaseException) -> str:
    code_fn = getattr(exc, "code", None)
    if not callable(code_fn):
        return ""
    try:
        code = code_fn()
    except Exception:
        return ""
    return str(getattr(code, "name", "") or code or "")


def _has_any(value: str, *needles: str) -> bool:
    return any(needle in value for needle in needles)
