"""Set up OTLP metric export from Python code."""

from __future__ import annotations

import logging
import threading
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from pyspark_otel._instrument_options import resolve_validation_mode
from pyspark_otel._module_state import ModuleProviderState

if TYPE_CHECKING:
    from pyspark_otel.config import OtelConfig, OtelHandle

logger = logging.getLogger("pyspark.otel.metric_export")

_lock = threading.Lock()
_configure_lock = threading.Lock()
_meter_provider = None
_state_generation = 0

_meter_state = ModuleProviderState(globals(), "_meter_provider")
_current_meter_provider = _meter_state.current
_set_meter_provider = _meter_state.set


def configure_metric_export(
    spark_session=None,
    *,
    destination: str = "",
    metrics_table: str = "otel_metrics",
    create_tables: bool = True,
    validation: str = "off",
    config: OtelConfig | None = None,
    endpoint: str = "",
    profile: str = "",
    service_name: str = "spark",
    export_interval_millis: int = 60000,
    metric_views: Sequence[Any] | None = None,
    console: bool = False,
) -> OtelHandle:
    """Install a MeterProvider that exports metrics to the resolved OTLP target."""
    validation_probe, validation_raise = resolve_validation_mode(validation)
    return _configure_metric_export(
        spark_session,
        destination=destination,
        metrics_table=metrics_table,
        create_tables=create_tables,
        validation_probe=validation_probe,
        raise_on_error=validation_raise,
        config=config,
        endpoint=endpoint,
        profile=profile,
        service_name=service_name,
        export_interval_millis=export_interval_millis,
        metric_views=metric_views,
        console=console,
    )


def _configure_metric_export(
    spark_session=None,
    *,
    destination: str = "",
    metrics_table: str = "otel_metrics",
    create_tables: bool = True,
    validation_probe: bool = False,
    raise_on_error: bool = False,
    config: OtelConfig | None = None,
    endpoint: str = "",
    profile: str = "",
    service_name: str = "spark",
    export_interval_millis: int = 60000,
    metric_views: Sequence[Any] | None = None,
    resource: Any = None,
    console: bool = False,
) -> OtelHandle:
    """Configure metric export, optionally reusing a pre-built Resource."""
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader

    from pyspark_otel._export_common import (
        bind_global_meter_provider,
        configure_standalone_export,
        unbind_global_meter_provider,
    )
    from pyspark_otel._metric_views import resolve_metric_views
    from pyspark_otel._signal_export import cleanup_signal_provider

    resolved_metric_views = resolve_metric_views(metric_views)

    def _provider_factory(setup, exporter, _plan):
        readers = []
        if exporter is not None:
            readers.append(
                PeriodicExportingMetricReader(
                    exporter,
                    export_interval_millis=export_interval_millis,
                )
            )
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
        return MeterProvider(resource=setup.resource, metric_readers=readers, views=resolved_metric_views)

    def _on_bound(_provider, _setup, metric_endpoint):
        logger.info(
            "Metric export configured: endpoint=%s protocol=%s",
            metric_endpoint,
            _setup.protocol,
        )
        return None

    with _configure_lock:
        with _lock:
            started_generation = _state_generation

        handle, provider = configure_standalone_export(
            spark_session,
            signal="metrics",
            config=config,
            destination=destination,
            table=metrics_table,
            endpoint=endpoint,
            profile=profile,
            service_name=service_name,
            create_tables=create_tables,
            validation_probe=validation_probe,
            raise_on_error=raise_on_error,
            provider_factory=_provider_factory,
            bind_provider=bind_global_meter_provider,
            unbind_provider=unbind_global_meter_provider,
            handle_name="configure_metric_export",
            close_callback=unconfigure_metric_export,
            on_bound=_on_bound,
            resource=resource,
            console=console,
        )

        with _lock:
            if started_generation != _state_generation:
                previous_provider = None
                stale_provider = provider
            else:
                previous_provider = _current_meter_provider()
                _set_meter_provider(provider)
                stale_provider = None
    if stale_provider is not None:
        cleanup_signal_provider(stale_provider, unbind_global_meter_provider)
        raise RuntimeError(
            "metric export configuration was cancelled by unconfigure_metric_export"
        )
    cleanup_signal_provider(previous_provider, unbind_global_meter_provider, keep_provider=provider)
    return handle


def unconfigure_metric_export() -> None:
    """Shut down the MeterProvider and reset the global provider."""
    global _state_generation
    with _lock:
        _state_generation += 1
        _unconfigure_metric_export_locked()


def _unconfigure_metric_export_locked() -> None:
    """Inner implementation; caller must hold ``_lock``."""
    from pyspark_otel._export_common import unbind_global_meter_provider
    from pyspark_otel._signal_export import unconfigure_signal_export_locked

    unconfigure_signal_export_locked(
        current_provider=_current_meter_provider,
        set_provider=_set_meter_provider,
        unbind_provider=unbind_global_meter_provider,
    )
