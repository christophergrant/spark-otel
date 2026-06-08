"""OpenTelemetry SDK setup for SDP instrumentation."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from dataclasses import replace
from typing import Any

from pyspark_otel._export_auth import _exception_log_summary
from pyspark_otel._export_common import (
    AuthHeaderProvider,
    build_otlp_exporter_from_plan,
)
from pyspark_otel._export_plan import SignalExportPlan, runtime_export_plan
from pyspark_otel.sdp.config import _get_spark_session

logger = logging.getLogger("pyspark.otel.sdp")

_PROVIDER_ATTRS = (
    ("_tracer_provider", "TracerProvider"),
    ("_meter_provider", "MeterProvider"),
    ("_logger_provider", "LoggerProvider"),
)
SeverityNumber: Any = None
LogRecord: Any = None


def _flush_sdp_provider(provider, name: str, *, timeout_millis: int, shutdown: bool = False) -> None:
    if provider is None:
        return
    try:
        if hasattr(provider, "force_flush"):
            provider.force_flush(timeout_millis=timeout_millis)
        if shutdown and hasattr(provider, "shutdown"):
            provider.shutdown()
    except Exception as e:
        logger.debug("SDP %s %s: %s", name, "shutdown" if shutdown else "flush", e)

try:
    from opentelemetry import trace  # noqa: F401
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter  # noqa: F401
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter  # noqa: F401
    from opentelemetry.metrics import get_meter_provider
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import Resource  # noqa: F401
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.trace import StatusCode  # noqa: F401
    _HAS_OTEL = True
except ImportError:
    _HAS_OTEL = False

_HAS_OTEL_LOGS = False
if _HAS_OTEL:
    try:
        from opentelemetry._logs import SeverityNumber  # noqa: F401
        from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter  # noqa: F401
        from opentelemetry.sdk._logs import LoggerProvider
        from opentelemetry.sdk._logs.export import SimpleLogRecordProcessor
        try:
            from opentelemetry.sdk._logs import LogRecord
        except ImportError:
            try:
                from opentelemetry.sdk._logs._internal import LogRecord
            except ImportError:
                from opentelemetry._logs import LogRecord  # noqa: F401
        _HAS_OTEL_LOGS = True
    except ImportError:
        pass

def _reimport_otel_sdk():
    """Re-import OTel SDK symbols into module globals after late install.

    Needed because ``%pip install opentelemetry-...`` in a SDP notebook runs
    after Python has already imported this module with ``_HAS_OTEL = False``.
    """
    global trace, OTLPSpanExporter, OTLPMetricExporter, get_meter_provider
    global MeterProvider, PeriodicExportingMetricReader, Resource
    global TracerProvider, SimpleSpanProcessor, StatusCode, _HAS_OTEL
    global SeverityNumber, LoggerProvider, LogRecord
    global SimpleLogRecordProcessor, OTLPLogExporter, _HAS_OTEL_LOGS

    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.metrics import get_meter_provider
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.trace import StatusCode
    _HAS_OTEL = True

    try:
        from opentelemetry._logs import SeverityNumber
        from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
        from opentelemetry.sdk._logs import LoggerProvider
        from opentelemetry.sdk._logs.export import SimpleLogRecordProcessor
        try:
            from opentelemetry.sdk._logs import LogRecord
        except ImportError:
            try:
                from opentelemetry.sdk._logs._internal import LogRecord
            except ImportError:
                from opentelemetry._logs import LogRecord
        _HAS_OTEL_LOGS = True
    except ImportError:
        pass


class _RefreshingExporter:
    """Exporter wrapper that rebuilds the delegate when refreshed headers change."""

    def __init__(
        self,
        exporter_factory: Callable[[dict[str, str]], Any],
        auth_provider: AuthHeaderProvider,
        base_headers: dict[str, str],
        *,
        signal: str,
    ):
        self._exporter_factory = exporter_factory
        self._auth_provider = auth_provider
        self._base_headers = dict(base_headers)
        self._header_lock = threading.Lock()
        self._delegate = None
        self._header_key: tuple[tuple[str, str], ...] | None = None
        self._signal = signal

    def _resolved_headers(self) -> dict[str, str]:
        headers = dict(self._base_headers)
        headers.update(self._auth_provider.headers())
        return headers

    def _delegate_for_export(self):
        headers = self._resolved_headers()
        header_key = tuple(sorted((str(key).lower(), str(value)) for key, value in headers.items()))
        with self._header_lock:
            if self._delegate is not None and self._header_key == header_key:
                return self._delegate
            previous = self._delegate
            delegate = self._exporter_factory(headers)
            self._delegate = delegate
            self._header_key = header_key

        if previous is not None:
            self._shutdown_delegate(previous)
        return delegate

    def _shutdown_delegate(self, delegate) -> None:
        fn = getattr(delegate, "shutdown", None)
        if fn is None:
            return
        try:
            fn()
        except Exception as exc:
            logger.debug("SDP exporter delegate shutdown failed: %s", _exception_log_summary(exc))

    def export(self, items, *args, **kwargs):
        try:
            delegate = self._delegate_for_export()
        except Exception as exc:
            logger.warning("Header refresh failed before export: %s", _exception_log_summary(exc))
            return _export_failure_result(self._signal)
        return delegate.export(items, *args, **kwargs)

    def shutdown(self, *args, **kwargs):
        with self._header_lock:
            delegate = self._delegate
            self._delegate = None
            self._header_key = None
        if delegate is None:
            return True
        fn = getattr(delegate, "shutdown", None)
        if fn is None:
            return True
        return fn(*args, **kwargs)

    def force_flush(self, *args, **kwargs):
        delegate = self._delegate
        if delegate is None:
            return True
        fn = getattr(delegate, "force_flush", None)
        if fn is None:
            return True

        if not args and not kwargs:
            kwargs = {"timeout_millis": 30000}

        return fn(*args, **kwargs)

    @property
    def _preferred_temporality(self):
        return getattr(self._delegate_for_export(), "_preferred_temporality", {})

    @property
    def _preferred_aggregation(self):
        return getattr(self._delegate_for_export(), "_preferred_aggregation", {})

    def __getattr__(self, name: str):
        delegate = self._delegate
        if delegate is None:
            raise AttributeError(name)
        return getattr(delegate, name)


def _export_failure_result(signal: str):
    if signal == "traces":
        from opentelemetry.sdk.trace.export import SpanExportResult

        return SpanExportResult.FAILURE
    if signal == "metrics":
        from opentelemetry.sdk.metrics.export import MetricExportResult

        return MetricExportResult.FAILURE
    if signal == "logs":
        from opentelemetry.sdk._logs.export import LogExportResult

        return LogExportResult.FAILURE
    return False


def _build_sdp_resource(service_name: str, runtime_ctx: dict[str, Any] | None):
    from pyspark_otel._resource_build import build_resource

    resource_keys = {
        "sdp.pipeline.id",
        "sdp.catalog",
        "sdp.schema",
    }
    extra_resource_attrs = {
        key: value
        for key, value in (runtime_ctx or {}).items()
        if key in resource_keys
    }
    return build_resource(
        _get_spark_session(),
        service_name,
        extra_attrs=extra_resource_attrs,
    )


def _build_sdp_exporter(plan: SignalExportPlan):
    if plan.auth_provider is None:
        exporter, _ = build_otlp_exporter_from_plan(plan)
        return exporter

    def _exporter_factory(headers: dict[str, str]):
        exporter, _ = build_otlp_exporter_from_plan(
            replace(plan, headers=headers, auth_provider=None)
        )
        return exporter

    return _RefreshingExporter(
        _exporter_factory,
        plan.auth_provider,
        plan.headers,
        signal=plan.signal,
    )


def _build_sdp_tracer_provider(
    resource,
    endpoint: str,
    protocol: str,
    headers: dict[str, str],
    traces_table: str,
    auth_provider: AuthHeaderProvider | None,
    transport,
    extra_exporters,
    *,
    console: bool = False,
    console_signals=None,
):
    console_enabled = bool(console and (not console_signals or "traces" in console_signals))
    if not traces_table and not console_enabled:
        return None

    export_plan = runtime_export_plan(
        None,
        endpoint=endpoint,
        protocol=protocol,
        headers=headers,
        tables={"traces": traces_table},
        transport=transport,
        timeout=10,
        extra_exporters=extra_exporters,
        auth_provider=auth_provider,
    )
    tracer_provider = TracerProvider(resource=resource)
    if endpoint and traces_table:
        span_exporter = _build_sdp_exporter(export_plan.primary("traces"))
        tracer_provider.add_span_processor(SimpleSpanProcessor(span_exporter))
        for plan in export_plan.extra("traces"):
            tracer_provider.add_span_processor(SimpleSpanProcessor(_build_sdp_exporter(plan)))
    if console_enabled:
        from pyspark_otel._console_export import build_console_span_exporter

        tracer_provider.add_span_processor(SimpleSpanProcessor(build_console_span_exporter()))
    return tracer_provider


def _build_sdp_meter_provider(
    resource,
    endpoint: str,
    protocol: str,
    headers: dict[str, str],
    metrics_table: str,
    auth_provider: AuthHeaderProvider | None,
    transport,
    extra_exporters,
    *,
    console: bool = False,
    console_signals=None,
):
    console_enabled = bool(console and (not console_signals or "metrics" in console_signals))
    if not metrics_table and not console_enabled:
        return None

    export_plan = runtime_export_plan(
        None,
        endpoint=endpoint,
        protocol=protocol,
        headers=headers,
        tables={"metrics": metrics_table},
        transport=transport,
        timeout=10,
        extra_exporters=extra_exporters,
        auth_provider=auth_provider,
    )
    try:
        metric_readers = []
        if endpoint and metrics_table:
            metric_exporter = _build_sdp_exporter(export_plan.primary("metrics"))
            metric_readers.extend(
                [
                    PeriodicExportingMetricReader(metric_exporter),
                    *[
                        PeriodicExportingMetricReader(_build_sdp_exporter(plan))
                        for plan in export_plan.extra("metrics")
                    ],
                ]
            )
        if console_enabled:
            from pyspark_otel._console_export import build_console_metric_exporter

            metric_readers.append(PeriodicExportingMetricReader(build_console_metric_exporter()))
        return MeterProvider(
            resource=resource,
            metric_readers=metric_readers,
        )
    except Exception:
        logger.debug("OTel metrics exporter not available")
        return None


def _build_sdp_logger_provider(
    resource,
    endpoint: str,
    protocol: str,
    headers: dict[str, str],
    logs_table: str,
    auth_provider: AuthHeaderProvider | None,
    transport,
    extra_exporters,
    *,
    console: bool = False,
    console_signals=None,
):
    console_enabled = bool(console and (not console_signals or "logs" in console_signals))
    if (not logs_table and not console_enabled) or not _HAS_OTEL_LOGS:
        return None, None

    export_plan = runtime_export_plan(
        None,
        endpoint=endpoint,
        protocol=protocol,
        headers=headers,
        tables={"logs": logs_table},
        transport=transport,
        timeout=10,
        extra_exporters=extra_exporters,
        auth_provider=auth_provider,
    )
    try:
        from pyspark_otel._otel_scope import get_logger_from_provider

        logger_provider = LoggerProvider(resource=resource)
        if endpoint and logs_table:
            log_exporter = _build_sdp_exporter(export_plan.primary("logs"))
            logger_provider.add_log_record_processor(SimpleLogRecordProcessor(log_exporter))
            for plan in export_plan.extra("logs"):
                logger_provider.add_log_record_processor(SimpleLogRecordProcessor(_build_sdp_exporter(plan)))
        if console_enabled:
            from pyspark_otel._console_export import build_console_log_exporter

            logger_provider.add_log_record_processor(SimpleLogRecordProcessor(build_console_log_exporter()))
        return logger_provider, get_logger_from_provider(logger_provider, "pyspark.otel.sdp")
    except Exception as exc:
        logger.debug("OTel log exporter not available: %s", exc)
        return None, None


def _configure_sdp_sdk(
    endpoint: str = "",
    protocol: str = "http/protobuf",
    service_name: str = "sdp-pipeline",
    traces_table: str = "",
    metrics_table: str = "",
    logs_table: str = "",
    auth_headers: dict[str, str] | None = None,
    auth_provider: AuthHeaderProvider | None = None,
    transport=None,
    runtime_ctx: dict[str, Any] | None = None,
    extra_exporters=None,
    console: bool = False,
    console_signals=None,
):
    """Configure TracerProvider + MeterProvider + LoggerProvider."""
    # Re-check OTel availability at call time (not import time) to handle
    # %pip install that runs after module import in SDP pipeline notebooks.
    # Both _HAS_OTEL and _HAS_OTEL_LOGS may be stale if the OTLP exporter
    # package was installed after the initial import.
    if not _HAS_OTEL or not _HAS_OTEL_LOGS:
        try:
            _reimport_otel_sdk()
            if _HAS_OTEL:
                logger.info("OpenTelemetry SDK detected (late import after %%pip install)")
        except ImportError:
            pass
    if not _HAS_OTEL:
        logger.warning("opentelemetry not available — spans will not be exported")
        return None, None, None, None, None, None

    if not endpoint and not console:
        logger.warning(
            "No OTLP endpoint configured — traces/metrics/logs will NOT be exported. "
            "Set endpoint= in instrument_sdp(), spark.otel.exporter.otlp.endpoint, "
            "or ensure spark.databricks.workspaceUrl / DATABRICKS_HOST is available."
        )
        from pyspark_otel._otel_scope import get_meter_from_provider
        from pyspark_otel._otel_scope import get_tracer as _schema_get_tracer

        tracer = _schema_get_tracer("pyspark.otel.sdp")
        try:
            meter = get_meter_from_provider(get_meter_provider(), "pyspark.otel.sdp")
        except Exception:
            meter = None
        return tracer, meter, None, None, None, None

    resource = _build_sdp_resource(service_name, runtime_ctx)
    headers = dict(auth_headers or {})
    tracer_provider = _build_sdp_tracer_provider(
        resource,
        endpoint,
        protocol,
        headers,
        traces_table,
        auth_provider,
        transport,
        extra_exporters,
        console=console,
        console_signals=console_signals,
    )
    meter_provider = _build_sdp_meter_provider(
        resource,
        endpoint,
        protocol,
        headers,
        metrics_table,
        auth_provider,
        transport,
        extra_exporters,
        console=console,
        console_signals=console_signals,
    )
    logger_provider, otel_logger = _build_sdp_logger_provider(
        resource,
        endpoint,
        protocol,
        headers,
        logs_table,
        auth_provider,
        transport,
        extra_exporters,
        console=console,
        console_signals=console_signals,
    )

    # Use local providers — avoid global set_tracer_provider / set_meter_provider
    # so re-instrumentation works without hitting OTel's single-assignment guard.
    from pyspark_otel._otel_scope import get_meter_from_provider, get_tracer_from_provider
    from pyspark_otel._otel_scope import get_tracer as _schema_get_tracer

    tracer = get_tracer_from_provider(tracer_provider, "pyspark.otel.sdp") if tracer_provider else _schema_get_tracer(
        "pyspark.otel.sdp"
    )
    meter = get_meter_from_provider(meter_provider, "pyspark.otel.sdp") if meter_provider else None

    logger.info("OTel SDK configured: endpoint=%s protocol=%s service=%s", endpoint, protocol, service_name)
    return tracer, meter, tracer_provider, meter_provider, otel_logger, logger_provider
