"""Set up OTLP trace export from Python code."""

from __future__ import annotations

import logging
import threading
from typing import TYPE_CHECKING, Any

from pyspark_otel._instrument_options import resolve_validation_mode
from pyspark_otel._module_state import ModuleProviderState

if TYPE_CHECKING:
    from pyspark_otel.config import OtelConfig, OtelHandle

logger = logging.getLogger("pyspark.otel.trace_export")

_lock = threading.Lock()
_tracer_provider = None

_tracer_state = ModuleProviderState(globals(), "_tracer_provider")
_current_tracer_provider = _tracer_state.current
_set_tracer_provider = _tracer_state.set


def configure_trace_export(
    spark_session=None,
    *,
    destination: str = "",
    traces_table: str = "otel_spans",
    create_tables: bool = True,
    validation: str = "off",
    config: OtelConfig | None = None,
    endpoint: str = "",
    profile: str = "",
    service_name: str = "spark",
    console: bool = False,
) -> OtelHandle:
    """Install a TracerProvider that exports spans to the resolved OTLP target."""
    validation_probe, validation_raise = resolve_validation_mode(validation)
    return _configure_trace_export(
        spark_session,
        destination=destination,
        traces_table=traces_table,
        create_tables=create_tables,
        validation_probe=validation_probe,
        raise_on_error=validation_raise,
        config=config,
        endpoint=endpoint,
        profile=profile,
        service_name=service_name,
        console=console,
    )


def _configure_trace_export(
    spark_session=None,
    *,
    destination: str = "",
    traces_table: str = "otel_spans",
    create_tables: bool = True,
    validation_probe: bool = False,
    raise_on_error: bool = False,
    config: OtelConfig | None = None,
    endpoint: str = "",
    profile: str = "",
    service_name: str = "spark",
    resource: Any = None,
    console: bool = False,
) -> OtelHandle:
    """Configure trace export, optionally reusing a pre-built Resource."""
    with _lock:
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        from pyspark_otel._export_common import bind_global_tracer_provider, unbind_global_tracer_provider
        from pyspark_otel._signal_export import configure_signal_export_locked

        def _provider_factory(setup, exporter, _plan):
            provider = TracerProvider(resource=setup.resource)
            if exporter is not None:
                provider.add_span_processor(BatchSpanProcessor(exporter))
            if console:
                from opentelemetry.sdk.trace.export import SimpleSpanProcessor

                from pyspark_otel._console_export import build_console_span_exporter

                provider.add_span_processor(SimpleSpanProcessor(build_console_span_exporter()))
            return provider

        def _on_bound(_provider, _setup, trace_endpoint):
            logger.info(
                "Trace export configured: endpoint=%s protocol=%s",
                trace_endpoint,
                _setup.protocol,
            )
            return None

        handle, _ = configure_signal_export_locked(
            spark_session=spark_session,
            signal="traces",
            current_provider=_current_tracer_provider,
            set_provider=_set_tracer_provider,
            config=config,
            destination=destination,
            table=traces_table,
            endpoint=endpoint,
            profile=profile,
            service_name=service_name,
            create_tables=create_tables,
            validation_probe=validation_probe,
            raise_on_error=raise_on_error,
            provider_factory=_provider_factory,
            bind_provider=bind_global_tracer_provider,
            unbind_provider=unbind_global_tracer_provider,
            handle_name="configure_trace_export",
            close_callback=unconfigure_trace_export,
            on_bound=_on_bound,
            resource=resource,
            console=console,
        )

    return handle


def unconfigure_trace_export() -> None:
    """Shut down the TracerProvider and reset the global provider."""
    with _lock:
        _unconfigure_trace_export_locked()


def _unconfigure_trace_export_locked() -> None:
    """Inner implementation; caller must hold ``_lock``."""
    from pyspark_otel._export_common import unbind_global_tracer_provider
    from pyspark_otel._signal_export import unconfigure_signal_export_locked

    unconfigure_signal_export_locked(
        current_provider=_current_tracer_provider,
        set_provider=_set_tracer_provider,
        unbind_provider=unbind_global_tracer_provider,
    )
