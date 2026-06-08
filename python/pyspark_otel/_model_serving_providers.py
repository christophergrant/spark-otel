"""Provider construction and teardown for model-serving instrumentation."""

from __future__ import annotations

import importlib
import logging
import os

from pyspark_otel._export_common import build_otlp_exporter_from_plan
from pyspark_otel._export_plan import SignalExportPlan

logger = logging.getLogger("pyspark.otel.model_serving")
_TRUE_ENV_VALUES = {"1", "true", "yes", "on"}


def configure_model_serving_providers(
    runtime,
    *,
    traces: bool,
    metrics: bool,
    logs: bool,
    capture_logging: bool | None,
    logger_name: str | None,
    log_level: int,
    export_interval_millis: int,
    console: bool = False,
    exporter_factory=None,
):
    exporter_factory = exporter_factory or make_exporter_from_plan
    tracer_provider = (
        configure_traces(
            runtime.resource,
            plan=runtime.signal_plan("traces"),
            exporter_factory=exporter_factory,
            console=console,
        )
        if traces
        else None
    )
    meter_provider = (
        configure_metrics(
            runtime.resource,
            plan=runtime.signal_plan("metrics"),
            export_interval_millis=export_interval_millis,
            exporter_factory=exporter_factory,
            console=console,
        )
        if metrics
        else None
    )
    attach_logging_handler = capture_logging_enabled(capture_logging)
    if not logs and not attach_logging_handler:
        return tracer_provider, meter_provider, None, None
    logger_provider, logging_handler = configure_logs(
        runtime.resource,
        plan=runtime.signal_plan("logs"),
        logger_name=logger_name,
        level=log_level,
        attach_handler=attach_logging_handler,
        exporter_factory=exporter_factory,
        console=console,
    )
    return tracer_provider, meter_provider, logger_provider, logging_handler


def configure_traces(resource, *, plan: SignalExportPlan, exporter_factory=None, console: bool = False):
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor

    from pyspark_otel._export_common import bind_global_tracer_provider

    provider = TracerProvider(resource=resource)
    if plan.endpoint or not console:
        exporter, _ = (exporter_factory or make_exporter_from_plan)(plan)
        provider.add_span_processor(BatchSpanProcessor(exporter))
    if console:
        from pyspark_otel._console_export import build_console_span_exporter

        provider.add_span_processor(SimpleSpanProcessor(build_console_span_exporter()))
    if not bind_global_tracer_provider(provider):
        logger.warning("Global TracerProvider already set outside pyspark_otel; traces may use the existing provider.")
    return provider


def configure_metrics(
    resource,
    *,
    plan: SignalExportPlan,
    export_interval_millis,
    exporter_factory=None,
    console: bool = False,
):
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader

    from pyspark_otel._export_common import bind_global_meter_provider
    from pyspark_otel._metric_views import resolve_metric_views

    readers = []
    exporter = None
    if plan.endpoint or not console:
        exporter, _ = (exporter_factory or make_exporter_from_plan)(plan)
        readers.append(PeriodicExportingMetricReader(exporter, export_interval_millis=export_interval_millis))
    if console:
        from pyspark_otel._console_export import build_console_metric_exporter

        readers.append(
            PeriodicExportingMetricReader(
                build_console_metric_exporter(
                    preferred_temporality=getattr(exporter, "_preferred_temporality", None),
                    preferred_aggregation=getattr(exporter, "_preferred_aggregation", None),
                ),
                export_interval_millis=export_interval_millis,
            )
        )
    provider = MeterProvider(resource=resource, metric_readers=readers, views=resolve_metric_views())
    if not bind_global_meter_provider(provider):
        logger.warning("Global MeterProvider already set outside pyspark_otel; metrics may use the existing provider.")
    return provider


def configure_logs(
    resource,
    *,
    plan: SignalExportPlan,
    logger_name,
    level,
    attach_handler,
    exporter_factory=None,
    console: bool = False,
):
    from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor, SimpleLogRecordProcessor

    from pyspark_otel._export_common import bind_global_logger_provider

    provider = LoggerProvider(resource=resource)
    if plan.endpoint or not console:
        exporter, _ = (exporter_factory or make_exporter_from_plan)(plan)
        provider.add_log_record_processor(BatchLogRecordProcessor(exporter))
    if console:
        from pyspark_otel._console_export import build_console_log_exporter

        provider.add_log_record_processor(SimpleLogRecordProcessor(build_console_log_exporter()))
    if not bind_global_logger_provider(provider):
        logger.warning("Global LoggerProvider already set outside pyspark_otel; logs may use the existing provider.")
    if not attach_handler:
        return provider, None
    handler = LoggingHandler(level=level, logger_provider=provider)
    from pyspark_otel.log_correlation import LogCorrelationFilter

    handler.addFilter(LogCorrelationFilter(resource_attrs=getattr(resource, "attributes", {})))
    target_logger = logging.getLogger(logger_name)
    target_logger.addHandler(handler)
    if target_logger.level == logging.NOTSET or target_logger.level > level:
        target_logger.setLevel(level)
    return provider, handler


def make_exporter_from_plan(plan: SignalExportPlan):
    return build_otlp_exporter_from_plan(
        plan,
        allow_sdk_default_endpoint=True,
        module_importer=importlib.import_module,
    )


def capture_logging_enabled(value: bool | None) -> bool:
    if value is not None:
        return bool(value)
    return os.getenv("PYSPARK_OTEL_MODEL_SERVING_CAPTURE_LOGGING", "").strip().lower() in _TRUE_ENV_VALUES


def severity_number(severity_text: str):
    from opentelemetry._logs import SeverityNumber

    normalized = str(severity_text or "").strip().upper()
    name = {"WARNING": "WARN", "CRITICAL": "FATAL"}.get(normalized, normalized)
    if name not in {"TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL"}:
        name = "INFO"
    return getattr(SeverityNumber, name)


def shutdown_model_serving_providers(*, tracer_provider, meter_provider, logger_provider, logging_handler) -> None:
    from pyspark_otel._export_common import (
        remove_logging_handler,
        shutdown_provider,
        unbind_global_logger_provider,
        unbind_global_meter_provider,
        unbind_global_tracer_provider,
    )

    if logging_handler is not None:
        remove_logging_handler(logging_handler)
    for provider, unbind in (
        (logger_provider, unbind_global_logger_provider),
        (meter_provider, unbind_global_meter_provider),
        (tracer_provider, unbind_global_tracer_provider),
    ):
        if provider is not None:
            unbind(provider)
            shutdown_provider(provider)
