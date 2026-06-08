"""OpenTelemetry setup for Databricks custom model serving."""

from __future__ import annotations

import logging
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pyspark_otel._instrument_options import resolve_validation_mode
from pyspark_otel._model_serving_payload import (
    MODEL_SERVING_BAGGAGE_FIELD,
    MODEL_SERVING_TRACEPARENT_FIELD,
    MODEL_SERVING_TRACESTATE_FIELD,
    extract_model_serving_trace_context,
    inject_model_serving_trace_context,
    model_serving_endpoint_telemetry_config,
    strip_model_serving_trace_context,
    traced_model_serving_predict,
)
from pyspark_otel._model_serving_providers import (
    configure_model_serving_providers as _configure_model_serving_providers,
)
from pyspark_otel._model_serving_providers import (
    severity_number as _severity_number,
)
from pyspark_otel._model_serving_providers import (
    shutdown_model_serving_providers,
)
from pyspark_otel._model_serving_runtime import (
    ModelServingRuntime as _ModelServingRuntime,
)
from pyspark_otel._model_serving_runtime import (
    resolve_model_serving_config as _resolve_model_serving_config,
)
from pyspark_otel._model_serving_runtime import (
    resolve_model_serving_runtime as _resolve_model_serving_runtime,
)
from pyspark_otel.config import OtelConfig, OtlpTransportConfig, normalize_signal_names

logger = logging.getLogger("pyspark.otel.model_serving")

_lock = threading.RLock()
_handle: ModelServingOtelHandle | None = None
_tracer_provider = None
_meter_provider = None
_logger_provider = None
_logging_handler: logging.Handler | None = None

__all__ = [
    "MODEL_SERVING_BAGGAGE_FIELD",
    "MODEL_SERVING_TRACEPARENT_FIELD",
    "MODEL_SERVING_TRACESTATE_FIELD",
    "ModelServingOtelHandle",
    "extract_model_serving_trace_context",
    "inject_model_serving_trace_context",
    "instrument_model_serving",
    "model_serving_endpoint_telemetry_config",
    "strip_model_serving_trace_context",
    "traced_model_serving_predict",
    "uninstrument_model_serving",
]


@dataclass
class ModelServingOtelHandle:
    resource: Any
    endpoint: str
    protocol: str
    traces_enabled: bool
    metrics_enabled: bool
    logs_enabled: bool
    config: OtelConfig | None = None
    tracer_provider: Any = None
    meter_provider: Any = None
    logger_provider: Any = None
    logging_handler: logging.Handler | None = None

    def tracer(self, name: str, version: str | None = None):
        from pyspark_otel._otel_scope import get_tracer as _schema_get_tracer
        from pyspark_otel._otel_scope import get_tracer_from_provider

        if self.tracer_provider is not None:
            return get_tracer_from_provider(self.tracer_provider, name, version)

        return _schema_get_tracer(name, version)

    def meter(self, name: str, version: str | None = None):
        from pyspark_otel._otel_scope import get_meter_from_provider

        if self.meter_provider is not None:
            return get_meter_from_provider(self.meter_provider, name, version)

        from opentelemetry import metrics

        return metrics.get_meter(name, version or "")

    def logger(self, name: str, version: str | None = None):
        from pyspark_otel._otel_scope import get_logger_from_provider

        if self.logger_provider is not None:
            return get_logger_from_provider(self.logger_provider, name, version)

        from opentelemetry._logs import get_logger

        return get_logger(name, version or "")

    def log(
        self,
        body,
        *,
        name: str = "pyspark_otel.model_serving",
        severity_text: str = "INFO",
        attributes: Mapping[str, Any] | None = None,
        event_name: str | None = None,
    ) -> None:
        from opentelemetry.context import get_current

        self.logger(name).emit(
            body=body,
            context=get_current(),
            severity_text=severity_text,
            severity_number=_severity_number(severity_text),
            attributes=dict(attributes or {}),
            event_name=event_name,
        )

    def force_flush(self, timeout_millis: int = 5000) -> None:
        for provider in (self.tracer_provider, self.meter_provider, self.logger_provider):
            if provider is None:
                continue
            try:
                provider.force_flush(timeout_millis=timeout_millis)
            except TypeError:
                provider.force_flush()
            except Exception:
                logger.debug("Failed to force flush %s", type(provider).__name__, exc_info=True)

    def shutdown(self) -> None:
        uninstrument_model_serving(self)

    def close(self) -> None:
        self.shutdown()

    def __enter__(self) -> ModelServingOtelHandle:
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.close()
        return False


def instrument_model_serving(
    *,
    destination: str | None = None,
    traces_table: str | None = None,
    logs_table: str | None = None,
    metrics_table: str | None = None,
    service_name: str = "",
    endpoint_id: str = "",
    endpoint_name: str = "",
    workspace_host: str = "",
    served_entity_name: str = "",
    model_name: str = "",
    model_version: str = "",
    workload_type: str = "",
    workload_size: str = "",
    resource_attributes: Mapping[str, Any] | None = None,
    signals: Sequence[str] | str | None = None,
    traces: bool = True,
    metrics: bool = True,
    logs: bool = True,
    capture_logging: bool | None = None,
    logger_name: str | None = None,
    log_level: int = logging.INFO,
    endpoint: str = "",
    protocol: str = "",
    headers: Mapping[str, str] | None = None,
    timeout: float | None = None,
    create_tables: bool = True,
    validation: str = "off",
    transport: OtlpTransportConfig | None = None,
    export_interval_millis: int = 60000,
    console: bool = False,
    config: OtelConfig | None = None,
) -> ModelServingOtelHandle:
    """Configure OpenTelemetry for Databricks custom model serving."""

    validation_probe, validation_raise = resolve_validation_mode(validation)
    selected_signals = normalize_signal_names(signals) if signals is not None else None
    if selected_signals is not None:
        traces = "traces" in selected_signals
        metrics = "metrics" in selected_signals
        logs = "logs" in selected_signals
    with _lock:
        _shutdown_locked(active_only=False)

        resolved_config = _resolve_model_serving_config(
            destination=destination,
            traces_table=traces_table,
            logs_table=logs_table,
            metrics_table=metrics_table,
            endpoint=endpoint,
            service_name=service_name,
            create_tables=create_tables,
            raise_on_error=validation_raise,
            transport=transport,
            config=config,
        )
        runtime = _resolve_model_serving_runtime(
            config=resolved_config,
            service_name=service_name,
            endpoint_id=endpoint_id,
            endpoint_name=endpoint_name,
            workspace_host=workspace_host,
            served_entity_name=served_entity_name,
            model_name=model_name,
            model_version=model_version,
            workload_type=workload_type,
            workload_size=workload_size,
            resource_attributes=resource_attributes,
            endpoint=endpoint,
            protocol=protocol,
            headers=headers,
            timeout=timeout,
            transport=transport,
        )

        tracer_provider = None
        meter_provider = None
        logger_provider = None
        logging_handler = None

        try:
            tracer_provider, meter_provider, logger_provider, logging_handler = _configure_model_serving_providers(
                runtime,
                traces=traces,
                metrics=metrics,
                logs=logs,
                capture_logging=capture_logging,
                logger_name=logger_name,
                log_level=log_level,
                export_interval_millis=export_interval_millis,
                console=console,
            )
            return _activate_model_serving_handle(
                runtime,
                tracer_provider=tracer_provider,
                meter_provider=meter_provider,
                logger_provider=logger_provider,
                logging_handler=logging_handler,
                traces=traces,
                metrics=metrics,
                validation_probe=validation_probe,
                validation_raise=validation_raise,
            )
        except Exception:
            shutdown_model_serving_providers(
                tracer_provider=tracer_provider,
                meter_provider=meter_provider,
                logger_provider=logger_provider,
                logging_handler=logging_handler,
            )
            raise


def uninstrument_model_serving(handle: ModelServingOtelHandle | None = None) -> None:
    """Shut down model-serving OpenTelemetry providers."""
    with _lock:
        if handle is not None and handle is not _handle:
            return
        _shutdown_locked(active_only=False)


def _activate_model_serving_handle(
    runtime: _ModelServingRuntime,
    *,
    tracer_provider,
    meter_provider,
    logger_provider,
    logging_handler,
    traces: bool,
    metrics: bool,
    validation_probe: bool,
    validation_raise: bool,
) -> ModelServingOtelHandle:
    global _handle, _tracer_provider, _meter_provider, _logger_provider, _logging_handler

    if runtime.config is not None and runtime.endpoint and validation_probe:
        from pyspark_otel.config import OtelHandle

        OtelHandle(None, runtime.config, name="instrument_model_serving")._auto_validate(
            raise_on_error=validation_raise
        )

    _tracer_provider = tracer_provider
    _meter_provider = meter_provider
    _logger_provider = logger_provider
    _logging_handler = logging_handler
    _handle = ModelServingOtelHandle(
        resource=runtime.resource,
        endpoint=runtime.endpoint,
        protocol=runtime.protocol,
        traces_enabled=traces,
        metrics_enabled=metrics,
        logs_enabled=logger_provider is not None,
        config=runtime.config,
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
        logger_provider=logger_provider,
        logging_handler=logging_handler,
    )
    return _handle


def _shutdown_locked(*, active_only: bool) -> None:
    global _handle, _tracer_provider, _meter_provider, _logger_provider, _logging_handler

    if active_only and _handle is None:
        return
    try:
        shutdown_model_serving_providers(
            tracer_provider=_tracer_provider,
            meter_provider=_meter_provider,
            logger_provider=_logger_provider,
            logging_handler=_logging_handler,
        )
    finally:
        _handle = None
        _tracer_provider = None
        _meter_provider = None
        _logger_provider = None
        _logging_handler = None
