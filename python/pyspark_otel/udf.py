"""Trace context helpers for PySpark UDFs running on executors."""

from __future__ import annotations

import logging
import threading
from contextlib import contextmanager
from typing import Any

from pyspark_otel._udf_attributes import _record_span_error, _udf_attributes
from pyspark_otel._udf_context import (
    _task_context,
    _trace_carrier,
    _traceparent_from_task_context,
    _worker_trace_export_settings,
)
from pyspark_otel._udf_sampling import (
    _infer_batch_size,
    _reserve_span_slot,
    _resolve_max_spans_per_task,
    _resolve_record_batch_size,
    _resolve_root_on_missing_parent,
    _resolve_sample_rate,
    _resolve_trace_enabled,
    _safe_len,
    _should_sample,
    _task_key_for_limit,
)
from pyspark_otel._version import __version__

logger = logging.getLogger("pyspark.otel.udf")

_WORKER_EXPORT_LOCK = threading.Lock()
_WORKER_EXPORT_CONFIG_KEY: tuple[str, ...] | None = None
_WORKER_EXPORT_UNAVAILABLE_KEY: tuple[str, ...] | None = None


def _ensure_worker_trace_export(tc: Any) -> None:
    """Lazily configure trace export inside Python worker processes."""
    global _WORKER_EXPORT_CONFIG_KEY, _WORKER_EXPORT_UNAVAILABLE_KEY

    try:
        from pyspark_otel.trace_export import _current_tracer_provider

        if _current_tracer_provider() is not None:
            return
    except Exception:
        return

    (
        endpoint,
        traces_table,
        service_name,
        protocol,
        auth_mode_setting,
        auth_token,
        auth_client_id,
        auth_client_secret,
        auth_token_url,
        auth_scopes,
    ) = _worker_trace_export_settings(tc)
    config_key = (
        endpoint,
        traces_table,
        service_name,
        protocol,
        auth_mode_setting,
        auth_token,
        auth_client_id,
        auth_client_secret,
        auth_token_url,
        auth_scopes,
    )
    if not endpoint or not traces_table:
        _WORKER_EXPORT_UNAVAILABLE_KEY = config_key
        return
    if _WORKER_EXPORT_CONFIG_KEY == config_key or _WORKER_EXPORT_UNAVAILABLE_KEY == config_key:
        return

    with _WORKER_EXPORT_LOCK:
        try:
            from pyspark_otel.trace_export import _current_tracer_provider

            if _current_tracer_provider() is not None:
                _WORKER_EXPORT_CONFIG_KEY = config_key
                return
        except Exception:
            _WORKER_EXPORT_UNAVAILABLE_KEY = config_key
            return

        try:
            from pyspark_otel.config import DatabricksTables, OtelAuthConfig, OtelConfig
            from pyspark_otel.trace_export import configure_trace_export

            if auth_token:
                auth_mode = "bearer"
            elif auth_client_id or auth_client_secret:
                auth_mode = "oauth"
            elif auth_mode_setting:
                auth_mode = auth_mode_setting
            else:
                auth_mode = "auto"
            configure_trace_export(
                None,
                config=OtelConfig(
                    endpoint=endpoint,
                    protocol=protocol,
                    service_name=service_name,
                    tables=DatabricksTables(traces=traces_table),
                    auth=OtelAuthConfig(
                        mode=auth_mode,
                        token=auth_token,
                        client_id=auth_client_id,
                        client_secret=auth_client_secret,
                        token_url=auth_token_url,
                        scopes=auth_scopes,
                    ),
                ),
                create_tables=False,
                validation="off",
            )
            _WORKER_EXPORT_CONFIG_KEY = config_key
        except Exception as exc:
            _WORKER_EXPORT_UNAVAILABLE_KEY = config_key
            logger.debug("Could not configure UDF worker trace export: %s", exc)


def _worker_tracer():
    try:
        from pyspark_otel.trace_export import _current_tracer_provider

        provider = _current_tracer_provider()
        if provider is not None:
            return provider.get_tracer("pyspark.otel.udf", __version__)
    except Exception:
        pass

    from opentelemetry import trace

    return trace.get_tracer("pyspark.otel.udf", __version__)


@contextmanager
def _start_udf_span(
    *,
    tc: Any,
    fn_name: str,
    udf_type: str,
    span_name: str | None,
    sample_rate: float | None,
    max_spans_per_task: int | None,
    root_on_missing_parent: bool | None,
    batch_size: int | None,
):
    if not _resolve_trace_enabled(tc):
        yield None
        return

    carrier = _trace_carrier(tc)
    has_parent = "traceparent" in carrier
    if not has_parent and not _resolve_root_on_missing_parent(tc, root_on_missing_parent):
        yield None
        return

    resolved_rate = _resolve_sample_rate(tc, sample_rate, udf_type)
    if not _should_sample(resolved_rate):
        yield None
        return

    task_key = _task_key_for_limit(tc)
    max_spans = _resolve_max_spans_per_task(tc, max_spans_per_task)
    if not _reserve_span_slot(task_key, max_spans):
        yield None
        return

    try:
        from opentelemetry import context
        from opentelemetry.propagate import get_global_textmap
    except ImportError:
        logger.debug("opentelemetry not available; UDF tracing disabled")
        yield None
        return

    _ensure_worker_trace_export(tc)
    parent_ctx = get_global_textmap().extract(carrier=carrier) if has_parent else None
    token = None
    tracer = _worker_tracer()
    effective_name = span_name or f"udf.{fn_name}"

    try:
        if parent_ctx is not None:
            token = context.attach(parent_ctx)

        with tracer.start_as_current_span(effective_name) as span:
            for key, value in _udf_attributes(tc, fn_name, udf_type, batch_size).items():
                try:
                    span.set_attribute(key, value)
                except Exception:
                    pass
            try:
                yield span
            except Exception as exc:
                _record_span_error(span, exc)
                raise
    finally:
        if token is not None:
            context.detach(token)


def _copy_function_metadata(wrapper, fn):
    wrapper.__name__ = fn.__name__
    wrapper.__doc__ = fn.__doc__
    wrapper.__qualname__ = getattr(fn, "__qualname__", fn.__name__)
    return wrapper


def get_udf_trace_context() -> str | None:
    """Read the traceparent from TaskContext inside a UDF on an executor.

    Returns the W3C traceparent string or None.
    Works in both classic and Spark Connect mode.
    """
    tc = _task_context()
    return _traceparent_from_task_context(tc)


def trace_headers() -> dict[str, str]:
    """Return HTTP headers for propagating trace context from a UDF.

    Returns ``{"traceparent": "00-..."}`` if context is available.
    Includes ``tracestate`` when present.
    """
    return _trace_carrier(_task_context())


def traced_udf(
    returnType,
    span_name: str | None = None,
    *,
    sample_rate: float | None = None,
    max_spans_per_task: int | None = None,
    root_on_missing_parent: bool | None = None,
):
    """Decorator: wraps a scalar UDF to create a child span on the executor.

    Args:
        returnType: PySpark return type (same as ``@udf``).
        span_name: Optional span name. Defaults to ``udf.<function_name>``.
        sample_rate: Optional override in ``[0.0, 1.0]``.
        max_spans_per_task: Optional task-level span cap.
        root_on_missing_parent: Optional override for creating root spans when
            traceparent is missing.
    """
    from pyspark.sql.functions import udf

    def decorator(fn):
        fn_name = fn.__name__

        def wrapper(*args, **kwargs):
            tc = _task_context()
            with _start_udf_span(
                tc=tc,
                fn_name=fn_name,
                udf_type="scalar",
                span_name=span_name,
                sample_rate=sample_rate,
                max_spans_per_task=max_spans_per_task,
                root_on_missing_parent=root_on_missing_parent,
                batch_size=None,
            ):
                return fn(*args, **kwargs)

        return udf(_copy_function_metadata(wrapper, fn), returnType)

    return decorator


def traced_pandas_udf(
    returnType,
    functionType=None,
    span_name: str | None = None,
    *,
    sample_rate: float | None = None,
    max_spans_per_task: int | None = None,
    root_on_missing_parent: bool | None = None,
):
    """Decorator: wraps a pandas UDF to create a span per batch invocation."""
    from pyspark.sql.functions import pandas_udf

    def decorator(fn):
        fn_name = fn.__name__

        def wrapper(*args, **kwargs):
            tc = _task_context()
            batch_size = _infer_batch_size(args) if _resolve_record_batch_size(tc) else None
            with _start_udf_span(
                tc=tc,
                fn_name=fn_name,
                udf_type="pandas",
                span_name=span_name,
                sample_rate=sample_rate,
                max_spans_per_task=max_spans_per_task,
                root_on_missing_parent=root_on_missing_parent,
                batch_size=batch_size,
            ):
                return fn(*args, **kwargs)

        wrapped = _copy_function_metadata(wrapper, fn)
        if functionType is None:
            return pandas_udf(wrapped, returnType=returnType)
        return pandas_udf(wrapped, returnType=returnType, functionType=functionType)

    return decorator


def traced_map_in_pandas(
    fn,
    span_name: str | None = None,
    *,
    sample_rate: float | None = None,
    max_spans_per_task: int | None = None,
    root_on_missing_parent: bool | None = None,
):
    """Wrap a mapInPandas function to create one span per iterator invocation."""
    fn_name = fn.__name__

    def wrapper(iterator):
        tc = _task_context()
        batch_count = 0
        row_count = 0

        with _start_udf_span(
            tc=tc,
            fn_name=fn_name,
            udf_type="mapInPandas",
            span_name=span_name,
            sample_rate=sample_rate,
            max_spans_per_task=max_spans_per_task,
            root_on_missing_parent=root_on_missing_parent,
            batch_size=None,
        ) as span:
            for batch in fn(iterator):
                batch_count += 1
                size = _safe_len(batch)
                if size is not None:
                    row_count += size
                yield batch

            if span is not None:
                try:
                    span.set_attribute("spark.udf.batch.count", batch_count)
                    if _resolve_record_batch_size(tc):
                        span.set_attribute("spark.udf.batch.size", row_count)
                except Exception:
                    pass

    return _copy_function_metadata(wrapper, fn)


def traced_apply_in_arrow(
    fn,
    span_name: str | None = None,
    *,
    sample_rate: float | None = None,
    max_spans_per_task: int | None = None,
    root_on_missing_parent: bool | None = None,
):
    """Wrap an applyInArrow function to create a span per invocation."""
    import inspect

    fn_name = fn.__name__
    param_count = len(inspect.signature(fn).parameters)

    if param_count == 1:
        def wrapper(data):
            tc = _task_context()
            batch_size = _safe_len(data) if _resolve_record_batch_size(tc) else None
            with _start_udf_span(
                tc=tc,
                fn_name=fn_name,
                udf_type="applyInArrow",
                span_name=span_name,
                sample_rate=sample_rate,
                max_spans_per_task=max_spans_per_task,
                root_on_missing_parent=root_on_missing_parent,
                batch_size=batch_size,
            ):
                return fn(data)

        return _copy_function_metadata(wrapper, fn)

    if param_count == 2:
        def wrapper(key, data):
            tc = _task_context()
            batch_size = _safe_len(data) if _resolve_record_batch_size(tc) else None
            with _start_udf_span(
                tc=tc,
                fn_name=fn_name,
                udf_type="applyInArrow",
                span_name=span_name,
                sample_rate=sample_rate,
                max_spans_per_task=max_spans_per_task,
                root_on_missing_parent=root_on_missing_parent,
                batch_size=batch_size,
            ):
                return fn(key, data)

        return _copy_function_metadata(wrapper, fn)

    # Keep explicit failure semantics aligned with applyInArrow expectations.
    raise ValueError(
        "applyInArrow function must accept either 1 argument (data) or 2 arguments (key, data)"
    )
