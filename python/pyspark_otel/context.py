"""Trace context propagation from PySpark to the JVM OtelSparkListener."""

from contextlib import contextmanager
from dataclasses import dataclass

from opentelemetry import trace
from opentelemetry.propagate import get_global_textmap

import pyspark_otel.connect as connect_mod
from pyspark_otel._otel_scope import get_tracer as _schema_get_tracer
from pyspark_otel._otel_scope import get_tracer_from_provider
from pyspark_otel.resource import DatabricksResourceDetector

_RUN_CONTEXT_CACHE_ATTR = "_pyspark_otel_databricks_run_context"
_RUN_CONTEXT_KEYS = (
    "databricks.job.run.id",
    "databricks.job.run.task.id",
)
_RUN_CONTEXT_TAG_PREFIXES = tuple(f"{key}:" for key in _RUN_CONTEXT_KEYS)
_PROPAGATED_LOCAL_PROPERTIES = ("traceparent", "tracestate", "baggage")


@dataclass(frozen=True)
class _InjectedSparkContext:
    traceparent: str | None
    owned_tags: tuple[str, ...]


def _global_tracer(name: str):
    provider = trace.get_tracer_provider()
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


def _get_tracer():
    """Prefer the active global tracer; fall back to the Connect-local tracer."""
    tracer = _global_tracer("pyspark.otel")
    if tracer is not None:
        return tracer

    try:
        from pyspark_otel.trace_export import _current_tracer_provider

        tracer_provider = _current_tracer_provider()
        if tracer_provider is not None:
            return get_tracer_from_provider(tracer_provider, "pyspark.otel")
    except Exception:
        pass

    try:
        accessor = getattr(connect_mod, "get_local_tracer_provider", None)
        tracer_provider = accessor() if callable(accessor) else None
        if tracer_provider is not None:
            return get_tracer_from_provider(tracer_provider, "pyspark.otel")
    except Exception:
        pass
    return _schema_get_tracer("pyspark.otel")


def _set_local_property(spark_session, key: str, value: str) -> None:
    """Set a SparkContext local property, propagating to executor TaskContext."""
    try:
        spark_session.sparkContext.setLocalProperty(key, value)
    except Exception:
        # Spark Connect sessions don't have sparkContext — context propagation
        # is handled by the gRPC interceptor via addTag instead.
        pass


def _get_spark_tags(spark_session) -> set[str]:
    try:
        tags = spark_session.getTags()
    except Exception:
        return set()
    try:
        return {tag for tag in tags if isinstance(tag, str)}
    except Exception:
        return set()


def _detect_run_context(spark_session) -> dict[str, str]:
    cached = getattr(spark_session, _RUN_CONTEXT_CACHE_ATTR, None)
    if isinstance(cached, dict) and cached:
        return {key: value for key, value in cached.items() if isinstance(value, str) and value}

    try:
        attrs = DatabricksResourceDetector(spark_session).detect_attributes()
    except Exception:
        return {}

    run_context = {
        key: value
        for key in _RUN_CONTEXT_KEYS
        if isinstance((value := attrs.get(key)), str) and value
    }
    if run_context:
        try:
            setattr(spark_session, _RUN_CONTEXT_CACHE_ATTR, dict(run_context))
        except Exception:
            pass
    return run_context


def _build_context_tags(traceparent: str | None, run_context: dict[str, str]) -> list[str]:
    tags: list[str] = []
    if traceparent:
        tags.append(f"traceparent:{traceparent}")
    for key in _RUN_CONTEXT_KEYS:
        value = run_context.get(key)
        if value:
            tags.append(f"{key}:{value}")
    return tags


def _inject_spark_context(spark_session) -> _InjectedSparkContext:
    carrier: dict = {}
    get_global_textmap().inject(carrier)
    traceparent = carrier.get("traceparent")
    run_context = _detect_run_context(spark_session)
    existing_tags = _get_spark_tags(spark_session)
    owned_tags: list[str] = []

    for tag in _build_context_tags(traceparent, run_context):
        if tag in existing_tags:
            continue
        spark_session.addTag(tag)
        owned_tags.append(tag)

    for key in _PROPAGATED_LOCAL_PROPERTIES:
        value = carrier.get(key)
        if value:
            _set_local_property(spark_session, key, value)
    for key, value in run_context.items():
        _set_local_property(spark_session, key, value)

    return _InjectedSparkContext(traceparent=traceparent, owned_tags=tuple(owned_tags))


def _clear_injected_spark_context(spark_session, injected: _InjectedSparkContext) -> None:
    for tag in injected.owned_tags:
        try:
            spark_session.removeTag(tag)
        except Exception:
            pass


def inject_trace_context(spark_session) -> str | None:
    """Inject the current OTel span's context into Spark.

    Propagates via two mechanisms:
    - ``addTag("traceparent:...")`` — read by the JVM-side OtelSparkListener
      from job properties.
    - ``sparkContext.setLocalProperty("traceparent", ...)`` — read by Python
      executor workers via ``TaskContext.getLocalProperty("traceparent")``,
      enabling ``trace_headers()`` and UDF wrapper spans.

    Returns the traceparent value, or None if no active span.
    """
    return _inject_spark_context(spark_session).traceparent


def clear_trace_context(spark_session, traceparent: str | _InjectedSparkContext | None = None) -> None:
    """Remove trace context tag from Spark.

    Only clears the addTag-based tag (which is snapshot-based and safe to remove
    after jobs complete). Does NOT clear the setLocalProperty value — that's a
    live thread-local read by executor workers, and clearing it races with
    still-running tasks. It gets overwritten on the next inject_trace_context call.
    """
    if isinstance(traceparent, _InjectedSparkContext):
        _clear_injected_spark_context(spark_session, traceparent)
    elif traceparent:
        spark_session.removeTag(f"traceparent:{traceparent}")
    else:
        for tag in list(spark_session.getTags()):
            if tag.startswith("traceparent:") or any(tag.startswith(prefix) for prefix in _RUN_CONTEXT_TAG_PREFIXES):
                spark_session.removeTag(tag)


@contextmanager
def traced_spark(spark_session, name: str, **span_kwargs):
    """Context manager: create a span and propagate its context to Spark.

    Usage::

        with traced_spark(spark, "etl.load_customers") as span:
            df = spark.sql("SELECT * FROM customers")
            result = df.collect()

    All Spark jobs triggered inside the block become children of this span.
    Works with both classic SparkSession and Spark Connect.
    """
    tracer = _get_tracer()
    with tracer.start_as_current_span(name, **span_kwargs) as span:
        injected = _inject_spark_context(spark_session)
        try:
            yield span
        finally:
            _clear_injected_spark_context(spark_session, injected)
