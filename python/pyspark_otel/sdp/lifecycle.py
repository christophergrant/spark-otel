"""Lifecycle orchestration for SDP instrumentation."""

from __future__ import annotations

import atexit
import importlib
import json
import logging
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pyspark_otel.sdp.sdk as _sdp_sdk
from pyspark_otel._instrument_options import resolve_validation_mode
from pyspark_otel._version import __version__
from pyspark_otel.config import OtelConfig, normalize_signal_names
from pyspark_otel.sdp.config import (
    _collect_runtime_context,
    _get_spark_session,
    _resolve_sdp_config,
    _resolved_sdp_otel_config,
)
from pyspark_otel.sdp.handler import SdpEventHandler
from pyspark_otel.sdp.sdk import _configure_sdp_sdk
from pyspark_otel.streaming import clean_query_name
from pyspark_otel.telemetry_policy import sanitize_telemetry_attributes

if TYPE_CHECKING:
    from pyspark_otel.config import OtelHandle

logger = logging.getLogger("pyspark.otel.sdp")

_sdp_lock = threading.Lock()
_active_handler: SdpEventHandler | None = None
_hook_registered: bool = False
_atexit_registered: bool = False

_heartbeat_thread: threading.Thread | None = None
_heartbeat_stop = threading.Event()


def _stop_heartbeat(join_timeout_s: float = 1.0) -> None:
    """Stop the heartbeat thread and clear its process-global state."""
    global _heartbeat_thread, _heartbeat_stop

    stop_event = _heartbeat_stop
    thread = _heartbeat_thread
    stop_event.set()
    if thread is not None and thread.is_alive():
        thread.join(timeout=join_timeout_s)
    _heartbeat_thread = None
    _heartbeat_stop = threading.Event()


def _start_heartbeat(
    spark,
    meter,
    otel_logger,
    interval_s: float,
    service_name: str,
    runtime_ctx: dict,
):
    """Spawn a daemon thread that emits a periodic heartbeat listing active streams."""
    global _heartbeat_thread, _heartbeat_stop

    _stop_heartbeat()
    stop_event = threading.Event()
    _heartbeat_stop = stop_event

    active_streams_gauge_values: dict[str, float] = {}
    active_streams_missing_counts: dict[str, int] = {}
    gauge_lock = threading.Lock()

    if meter is not None:

        def _observe_active_streams(_options):
            with gauge_lock:
                points = list(active_streams_gauge_values.items())
            try:
                from opentelemetry.metrics import Observation
            except ImportError:
                return []
            return [
                Observation(value, {"spark.streaming.query.name": name})
                for name, value in points
            ]

        meter.create_observable_gauge(
            "sdp.heartbeat.active_streams",
            description="Number of active streaming queries (1=alive, 0=terminated)",
            callbacks=[_observe_active_streams],
        )

    pipeline_id = runtime_ctx.get("sdp.pipeline.id", "")
    pipeline_name = runtime_ctx.get("sdp.pipeline.name", "")

    def _heartbeat_loop():
        while not stop_event.is_set():
            try:
                active = spark.streams.active
                stream_names = []
                with gauge_lock:
                    seen = set()
                    for sq in active:
                        raw = sq.name or str(sq.id)
                        clean = clean_query_name(raw)
                        stream_names.append(clean)
                        active_streams_gauge_values[clean] = 1.0
                        active_streams_missing_counts[clean] = 0
                        seen.add(clean)
                    for name in list(active_streams_gauge_values):
                        if name not in seen:
                            missing_count = active_streams_missing_counts.get(name, 0) + 1
                            if missing_count >= 2:
                                active_streams_gauge_values.pop(name, None)
                                active_streams_missing_counts.pop(name, None)
                            else:
                                active_streams_gauge_values[name] = 0.0
                                active_streams_missing_counts[name] = missing_count

                if otel_logger is not None and _sdp_sdk._HAS_OTEL_LOGS:
                    attrs = {
                        "event.name": "sdp.heartbeat",
                        "sdp.pipeline.id": pipeline_id,
                        "sdp.pipeline.name": pipeline_name,
                        "sdp.heartbeat.active_stream_count": len(stream_names),
                    }
                    body = json.dumps(
                        {
                            "service": service_name,
                            "pipeline_id": pipeline_id,
                            "pipeline_name": pipeline_name,
                            "active_streams": stream_names,
                            "active_count": len(stream_names),
                        }
                    )
                    record = _sdp_sdk.LogRecord(
                        timestamp=int(time.time() * 1_000_000_000),
                        severity_number=_sdp_sdk.SeverityNumber.INFO,
                        severity_text="INFO",
                        body=body,
                        attributes=sanitize_telemetry_attributes(attrs),
                        span_id=0,
                        trace_id=0,
                    )
                    otel_logger.emit(record)

                logger.debug(
                    "heartbeat: %d active streams: %s",
                    len(stream_names),
                    stream_names,
                )
            except Exception as e:
                logger.debug("heartbeat error: %s", e)

            stop_event.wait(interval_s)

    thread = threading.Thread(target=_heartbeat_loop, daemon=True, name="sdp-heartbeat")
    thread.start()
    _heartbeat_thread = thread
    logger.info("Heartbeat thread started (interval=%ss)", interval_s)


def _register_stop_sdp_atexit() -> None:
    """Register ``stop_sdp`` at process exit once per interpreter."""
    global _atexit_registered

    if _atexit_registered:
        return
    atexit.register(stop_sdp)
    _atexit_registered = True


def _unregister_stop_sdp_atexit() -> None:
    """Remove the explicit SDP shutdown hook after manual teardown."""
    global _atexit_registered

    if not _atexit_registered:
        return
    try:
        atexit.unregister(stop_sdp)
    except Exception:
        logger.debug("Failed to unregister SDP shutdown atexit hook", exc_info=True)
    _atexit_registered = False


def _uninstrument_sdp_streaming() -> None:
    """Best-effort removal of the shared streaming listener."""
    try:
        from pyspark_otel.streaming import uninstrument_streaming

        uninstrument_streaming(_get_spark_session())
    except Exception:
        pass


@dataclass(frozen=True)
class _SdpInstrumentationRuntime:
    resolved: Any
    config: OtelConfig | None
    runtime_ctx: dict[str, Any]
    tracer_provider: Any
    meter_provider: Any
    logger_provider: Any
    otel_logger: Any


def _activate_sdp_handler_locked(
    *,
    destination: str,
    traces_table: str,
    metrics_table: str,
    logs_table: str,
    endpoint: str,
    service_name: str,
    auth_headers: dict[str, str] | None,
    create_tables: bool,
    max_allowable_consecutive_failures: int | None,
    max_events_per_update: int,
    config: OtelConfig | None,
    selected_signals: tuple[str, ...] | None,
    validation_raise: bool,
    console: bool,
    extra_exporters: list[dict[str, Any]] | None,
) -> _SdpInstrumentationRuntime:
    global _active_handler, _hook_registered

    if _active_handler is not None:
        _stop_heartbeat()
        _uninstrument_sdp_streaming()
        _teardown_active_handler_locked()

    if config is None and destination:
        from pyspark_otel.runtime_config import resolve_config as _resolve_unified

        spark = _get_spark_session()
        config = _resolve_unified(
            spark,
            destination=destination,
            traces_table=traces_table or None,
            metrics_table=metrics_table or None,
            logs_table=logs_table or None,
            endpoint=endpoint or None,
            service_name=service_name or None,
            create_tables=create_tables,
            signals=selected_signals,
            raise_on_error=validation_raise,
        )

    runtime_ctx = _collect_runtime_context()
    logger.debug("SDP runtime context: %s", runtime_ctx)

    resolved = _resolve_sdp_config(
        endpoint=endpoint,
        service_name=service_name,
        traces_table=traces_table,
        metrics_table=metrics_table,
        logs_table=logs_table,
        auth_headers=auth_headers,
        extra_exporters=extra_exporters,
        config=config,
        signals=selected_signals,
        raise_on_error=validation_raise,
    )

    tracer, meter, tracer_provider, meter_provider, otel_logger, logger_provider = _configure_sdp_sdk(
        endpoint=resolved.endpoint,
        protocol=resolved.protocol,
        service_name=resolved.service_name,
        traces_table=resolved.tables.traces,
        metrics_table=resolved.tables.metrics,
        logs_table=resolved.tables.logs,
        auth_headers=dict(resolved.headers),
        auth_provider=resolved.auth_provider,
        transport=resolved.transport,
        runtime_ctx=runtime_ctx,
        extra_exporters=list(resolved.extra_exporters),
        console=console,
        console_signals=selected_signals,
    )

    _active_handler = SdpEventHandler(
        tracer=tracer,
        meter=meter,
        runtime_ctx=runtime_ctx,
        max_events_per_update=max_events_per_update,
        otel_logger=otel_logger,
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
        logger_provider=logger_provider,
    )

    if not _hook_registered:
        hook_kwargs = {}
        if max_allowable_consecutive_failures is not None:
            hook_kwargs["max_allowable_consecutive_failures"] = max_allowable_consecutive_failures

        registered = _register_pipelines_hook(hook_kwargs)

        if not registered:
            logger.warning(
                "pyspark.pipelines is not available; event hook not registered. "
                "Are you inside a SDP pipeline?"
            )
        else:
            _hook_registered = True

    return _SdpInstrumentationRuntime(
        resolved=resolved,
        config=config,
        runtime_ctx=runtime_ctx,
        tracer_provider=tracer_provider,
        meter_provider=meter_provider,
        logger_provider=logger_provider,
        otel_logger=otel_logger,
    )


def _instrument_sdp_readstream_options(otel_logger) -> None:
    try:
        from pyspark_otel.readstream import instrument_readstream_options

        instrument_readstream_options(
            otel_logger=otel_logger,
            spark_session=_get_spark_session(),
        )
    except Exception:
        pass


def _register_sdp_streaming_listener(
    runtime: _SdpInstrumentationRuntime,
    *,
    enabled: bool,
    emit_logs: bool,
    emit_spans: bool,
) -> None:
    if not enabled:
        return
    try:
        from pyspark_otel.streaming import register_streaming_listener

        logger_provider = runtime.logger_provider
        meter_provider = runtime.meter_provider
        tracer_provider = runtime.tracer_provider
        register_streaming_listener(
            _get_spark_session(),
            emit_logs=emit_logs,
            emit_spans=emit_spans,
            otel_logger=(
                logger_provider.get_logger("pyspark.otel.streaming", __version__)
                if logger_provider
                else None
            ),
            meter=(
                meter_provider.get_meter("pyspark.otel.streaming", __version__)
                if meter_provider
                else None
            ),
            tracer=(
                tracer_provider.get_tracer("pyspark.otel.streaming", __version__)
                if tracer_provider
                else None
            ),
        )
        logger.info("StreamingQueryListener registered via instrument_sdp")
    except Exception as exc:
        logger.debug("StreamingQueryListener registration skipped: %s", exc)


def _start_sdp_runtime_heartbeat(
    runtime: _SdpInstrumentationRuntime,
    *,
    interval_s: float,
    fallback_service_name: str,
) -> None:
    if interval_s <= 0:
        return
    meter_provider = runtime.meter_provider
    logger_provider = runtime.logger_provider
    _start_heartbeat(
        spark=_get_spark_session(),
        meter=meter_provider.get_meter("pyspark.otel.heartbeat", __version__) if meter_provider else None,
        otel_logger=(
            logger_provider.get_logger("pyspark.otel.heartbeat", __version__)
            if logger_provider
            else None
        ),
        interval_s=interval_s,
        service_name=runtime.resolved.service_name or fallback_service_name or "sdp-pipeline",
        runtime_ctx=runtime.runtime_ctx,
    )


def _instrument_sdp_impl(
    *,
    destination: str = "",
    traces_table: str = "",
    metrics_table: str = "",
    logs_table: str = "",
    endpoint: str = "",
    service_name: str = "sdp-pipeline",
    auth_headers: dict[str, str] | None = None,
    create_tables: bool = True,
    validation: str = "off",
    max_allowable_consecutive_failures: int | None = None,
    max_events_per_update: int = 50000,
    config: OtelConfig | None = None,
    signals: Sequence[str] | str | None = None,
    instrument_streaming: bool = True,
    streaming_emit_logs: bool = True,
    streaming_emit_spans: bool = True,
    heartbeat_interval_s: float = 60,
    console: bool = False,
    extra_exporters: list[dict[str, Any]] | None = None,
) -> OtelHandle:
    """Register a SDP event hook that emits OTel telemetry for pipeline updates."""
    validation_probe, validation_raise = resolve_validation_mode(validation)
    selected_signals = normalize_signal_names(signals) if signals is not None else None
    if not _sdp_sdk._HAS_OTEL or not _sdp_sdk._HAS_OTEL_LOGS:
        try:
            _sdp_sdk._reimport_otel_sdk()
        except Exception:
            pass

    with _sdp_lock:
        runtime = _activate_sdp_handler_locked(
            destination=destination,
            traces_table=traces_table,
            metrics_table=metrics_table,
            logs_table=logs_table,
            endpoint=endpoint,
            service_name=service_name,
            auth_headers=auth_headers,
            create_tables=create_tables,
            max_allowable_consecutive_failures=max_allowable_consecutive_failures,
            max_events_per_update=max_events_per_update,
            config=config,
            selected_signals=selected_signals,
            validation_raise=validation_raise,
            console=console,
            extra_exporters=extra_exporters,
        )

    _instrument_sdp_readstream_options(runtime.otel_logger)
    _register_sdp_streaming_listener(
        runtime,
        enabled=instrument_streaming,
        emit_logs=streaming_emit_logs,
        emit_spans=streaming_emit_spans,
    )
    _start_sdp_runtime_heartbeat(
        runtime,
        interval_s=heartbeat_interval_s,
        fallback_service_name=service_name,
    )

    from pyspark_otel.config import OtelHandle

    otel_handle = OtelHandle(
        None,
        _resolved_sdp_otel_config(runtime.resolved, runtime.config),
        name="instrument_sdp",
        close_callback=stop_sdp,
    )
    try:
        if validation_probe and (
            not console
            or endpoint
            or destination
            or runtime.config is not None
            or any(runtime.resolved.tables.as_dict().values())
        ):
            otel_handle._auto_validate(raise_on_error=validation_raise)
    except Exception:
        stop_sdp()
        raise

    _register_stop_sdp_atexit()
    return otel_handle


instrument_sdp = _instrument_sdp_impl
instrument_sdp.__name__ = "instrument_sdp"
instrument_sdp.__doc__ = "Register the SDP event hook."


def stop_sdp() -> None:
    """Flush pending spans, shut down providers, and deactivate the handler."""
    _unregister_stop_sdp_atexit()
    _stop_heartbeat()
    _uninstrument_sdp_streaming()
    with _sdp_lock:
        _teardown_active_handler_locked()


def _teardown_active_handler_locked() -> None:
    """Flush and release the current handler while holding ``_sdp_lock``."""
    global _active_handler

    if _active_handler is None:
        return

    try:
        _active_handler.flush()
    except Exception as exc:
        logger.debug("SDP handler flush during shutdown: %s", exc)
    try:
        _shutdown_sdp_providers_locked()
    finally:
        _active_handler = None


def _shutdown_sdp_providers_locked() -> None:
    """Shut down the TracerProvider and MeterProvider stored on the active handler."""
    if not _sdp_sdk._HAS_OTEL:
        return
    handler = _active_handler
    for attr, name in _sdp_sdk._PROVIDER_ATTRS:
        _sdp_sdk._flush_sdp_provider(
            getattr(handler, attr, None) if handler else None,
            name,
            timeout_millis=5000,
            shutdown=True,
        )


def _register_pipelines_hook(kwargs: dict) -> bool:
    """Try registering via ``pyspark.pipelines.on_event_hook``."""
    return _register_event_hook("pyspark.pipelines", "pyspark.pipelines", kwargs)


def _register_event_hook(module_name: str, label: str, kwargs: dict) -> bool:
    try:
        on_event_hook = getattr(importlib.import_module(module_name), "on_event_hook")

        @on_event_hook(**kwargs)
        def _sdp_hook(event):
            handler = _active_handler
            if handler is not None:
                handler.handle_event(event)

        logger.info("SDP event hook registered via %s", label)
        return True
    except Exception:
        return False
