"""Small OpenTelemetry context helpers."""

from __future__ import annotations

from typing import Any


def is_instrumentation_suppressed() -> bool:
    """Return True when the active OTel context asks instrumentation to no-op."""
    try:
        from opentelemetry import context as otel_context
    except Exception:
        return False

    for key_name in ("_SUPPRESS_INSTRUMENTATION_KEY", "_SUPPRESS_HTTP_INSTRUMENTATION_KEY"):
        key = getattr(otel_context, key_name, None)
        if key is None:
            continue
        try:
            if bool(otel_context.get_value(key)):
                return True
        except Exception:
            continue
    return False


def attach_suppressed_context() -> Any:
    """Attach an OTel suppression context and return the detach token."""
    from opentelemetry import context as otel_context

    key = getattr(otel_context, "_SUPPRESS_INSTRUMENTATION_KEY", None)
    if key is None:
        return None
    return otel_context.attach(otel_context.set_value(key, True))
