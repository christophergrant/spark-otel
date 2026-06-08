"""OpenTelemetry instrumentation for Structured Streaming queries."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

import pyspark_otel._streaming_providers as _streaming_providers
from pyspark_otel._instrument_options import resolve_validation_mode
from pyspark_otel._lifecycle import LifecycleTransaction
from pyspark_otel._streaming_events import (
    _conf_bool as _conf_bool,
)
from pyspark_otel._streaming_events import (
    _emit_batch_span as _emit_batch_span,
)
from pyspark_otel._streaming_events import (
    _emit_error_span as _emit_error_span,
)
from pyspark_otel._streaming_events import (
    _value as _value,
)
from pyspark_otel._streaming_events import (
    clean_query_name as clean_query_name,
)
from pyspark_otel._streaming_logs import _safe_parse_progress, _StreamingLogEmitter
from pyspark_otel._streaming_metrics import _StreamingMetricsRecorder
from pyspark_otel._streaming_providers import (
    _get_otel_logger as _get_otel_logger,
)
from pyspark_otel._streaming_providers import (
    _get_otel_meter as _get_otel_meter,
)
from pyspark_otel._streaming_providers import (
    _get_otel_tracer as _get_otel_tracer,
)
from pyspark_otel._streaming_providers import (
    _provider_changed_or_active as _provider_changed_or_active,
)
from pyspark_otel._streaming_providers import (
    _set_streaming_local_providers as _set_streaming_local_providers,
)

logger = logging.getLogger("pyspark.otel.streaming")

try:
    from pyspark.sql.streaming.listener import StreamingQueryListener as _StreamingQueryListenerBase
except Exception:  # pragma: no cover - import depends on runtime PySpark shape
    class _StreamingQueryListenerBase:
        pass

if TYPE_CHECKING:
    from pyspark_otel.config import OtelConfig, OtelHandle


_listener = None
_listener_lock = threading.Lock()
_listener_generation = 0
_metrics_recorder = None
_metrics_recorder_meter = None


def _detach_listener_locked():
    global _listener
    listener = _listener
    _listener = None
    return listener


def _remove_listener(spark_session, listener) -> None:
    """Best-effort removal of a Spark streaming listener."""
    if listener is None or spark_session is None:
        return
    try:
        spark_session.streams.removeListener(listener)
    except Exception:
        logger.warning("Failed to remove streaming query listener", exc_info=True)
    logger.info("Streaming query listener removed")


def _remove_listener_locked(spark_session) -> None:
    """Best-effort removal of the process-global streaming listener."""
    listener = _detach_listener_locked()
    _remove_listener(spark_session, listener)


def _metrics_recorder_for_meter(meter):
    global _metrics_recorder, _metrics_recorder_meter
    with _listener_lock:
        if _metrics_recorder is None or _metrics_recorder_meter is not meter:
            _metrics_recorder = _StreamingMetricsRecorder(meter)
            _metrics_recorder_meter = meter
        return _metrics_recorder


def _configure_streaming_export_providers(
    spark_session,
    resolved_config,
    *,
    emit_logs: bool,
    emit_metrics: bool,
    emit_spans: bool,
    console: bool,
) -> None:
    from pyspark_otel.log_export import _current_logger_provider, configure_log_export
    from pyspark_otel.metric_export import _current_meter_provider, configure_metric_export
    from pyspark_otel.trace_export import _current_tracer_provider, configure_trace_export

    before_tracer_provider = _current_tracer_provider()
    before_logger_provider = _current_logger_provider()
    before_meter_provider = _current_meter_provider()

    if emit_spans:
        configure_trace_export(spark_session, config=resolved_config, console=console)
    if emit_logs and resolved_config.tables.logs:
        configure_log_export(spark_session, config=resolved_config, console=console)
    elif emit_logs and console:
        configure_log_export(spark_session, config=resolved_config, console=True)
    if emit_metrics and resolved_config.tables.metrics:
        configure_metric_export(spark_session, config=resolved_config, console=console)
    elif emit_metrics and console:
        configure_metric_export(
            spark_session,
            config=resolved_config,
            console=True,
            export_interval_millis=1000,
        )

    _set_streaming_local_providers(
        tracer_provider=_provider_changed_or_active(
            before_tracer_provider,
            _current_tracer_provider(),
            _streaming_providers._streaming_tracer_provider,
        ),
        logger_provider=_provider_changed_or_active(
            before_logger_provider,
            _current_logger_provider(),
            _streaming_providers._streaming_logger_provider,
        ),
        meter_provider=_provider_changed_or_active(
            before_meter_provider,
            _current_meter_provider(),
            _streaming_providers._streaming_meter_provider,
        ),
    )


def _rollback_streaming_export_providers() -> None:
    from pyspark_otel.log_export import unconfigure_log_export
    from pyspark_otel.metric_export import unconfigure_metric_export
    from pyspark_otel.trace_export import unconfigure_trace_export

    try:
        unconfigure_trace_export()
    except Exception:
        pass
    try:
        unconfigure_log_export()
    except Exception:
        pass
    try:
        unconfigure_metric_export()
    except Exception:
        pass
    _set_streaming_local_providers()


def instrument_streaming(
    spark_session,
    *,
    destination: str | None = None,
    traces_table: str | None = None,
    logs_table: str | None = None,
    metrics_table: str | None = None,
    endpoint: str | None = None,
    service_name: str | None = None,
    config: OtelConfig | None = None,
    create_tables: bool = True,
    validation: str = "off",
    signals: Sequence[str] | str | None = None,
    emit_logs: bool = True,
    emit_metrics: bool = True,
    emit_spans: bool = True,
    console: bool = False,
) -> OtelHandle:
    """Register a StreamingQueryListener that emits OTel telemetry."""
    from pyspark_otel.config import normalize_signal_names
    from pyspark_otel.runtime_config import resolve_config

    validation_probe, validation_raise = resolve_validation_mode(validation)
    selected_signals = normalize_signal_names(signals) if signals is not None else None
    if selected_signals is not None:
        emit_logs = "logs" in selected_signals
        emit_metrics = "metrics" in selected_signals
        emit_spans = "traces" in selected_signals
    from pyspark_otel._export_common import _has_explicit_standalone_otlp_routing

    console_only = bool(console) and not _has_explicit_standalone_otlp_routing(
        spark_session,
        config,
        destination=str(destination or ""),
        endpoint=str(endpoint or ""),
        profile="",
    )
    if console_only:
        from pyspark_otel.config import OtelConfig

        resolved_config = OtelConfig(service_name=service_name or "spark")
        validation_probe = False
        validation_raise = False
    else:
        resolved_config = resolve_config(
            spark_session,
            destination=destination,
            traces_table=traces_table,
            logs_table=logs_table,
            metrics_table=metrics_table,
            endpoint=endpoint,
            service_name=service_name,
            config=config,
            create_tables=create_tables,
            signals=selected_signals,
            raise_on_error=validation_raise,
        )
    rollback = LifecycleTransaction(logger=logger, context="streaming instrumentation rollback")

    try:
        _configure_streaming_export_providers(
            spark_session,
            resolved_config,
            emit_logs=emit_logs,
            emit_metrics=emit_metrics,
            emit_spans=emit_spans,
            console=console,
        )
        rollback.add(_rollback_streaming_export_providers)

        register_streaming_listener(
            spark_session,
            emit_logs=emit_logs,
            emit_metrics=emit_metrics,
            emit_spans=emit_spans,
        )
        rollback.callback(uninstrument_streaming, spark_session)

        from pyspark_otel.config import OtelHandle

        handle = OtelHandle(
            spark_session,
            resolved_config,
            name="instrument_streaming",
            close_callback=lambda: uninstrument_streaming(spark_session),
        )
        if validation_probe:
            handle._auto_validate(raise_on_error=validation_raise)
        rollback.commit()
        return handle
    except Exception:
        rollback.rollback()
        raise


def uninstrument_streaming(spark_session) -> None:
    """Remove the OTel streaming query listener."""
    global _listener_generation
    with _listener_lock:
        listener = _detach_listener_locked()
        _listener_generation += 1
        _set_streaming_local_providers()
    _remove_listener(spark_session, listener)
    try:
        from pyspark_otel.readstream import uninstrument_readstream_options
        uninstrument_readstream_options()
    except Exception:
        logger.warning("Failed to uninstrument readStream option capture", exc_info=True)


def register_streaming_listener(
    spark_session,
    *,
    emit_logs: bool,
    emit_spans: bool,
    emit_metrics: bool = True,
    otel_logger=None,
    meter=None,
    tracer=None,
):
    """Install the process-global streaming listener, replacing any existing one."""
    global _listener, _listener_generation

    try:
        from pyspark_otel.readstream import instrument_readstream_options
        instrument_readstream_options(
            otel_logger=(otel_logger or _get_otel_logger()) if emit_logs else None,
            spark_session=spark_session,
        )
    except Exception:
        logger.warning("Failed to instrument readStream option capture", exc_info=True)

    resolved_meter = meter or _get_otel_meter() if emit_metrics else None
    metrics_recorder = _metrics_recorder_for_meter(resolved_meter) if resolved_meter is not None else None

    new_listener = _OtelStreamingListener(
        spark_session,
        emit_logs=emit_logs,
        emit_spans=emit_spans,
        emit_metrics=emit_metrics,
        otel_logger=otel_logger,
        meter=resolved_meter,
        tracer=tracer,
        metrics_recorder=metrics_recorder,
    )
    with _listener_lock:
        old_listener = _detach_listener_locked()
        _listener_generation += 1
        generation = _listener_generation
    _remove_listener(spark_session, old_listener)
    try:
        spark_session.streams.addListener(new_listener)
    except Exception:
        with _listener_lock:
            if _listener_generation == generation:
                _listener = None
        raise
    with _listener_lock:
        if _listener_generation == generation:
            _listener = new_listener
            logger.info("Streaming query listener registered")
            return new_listener
    _remove_listener(spark_session, new_listener)
    return new_listener


def _query_name_cleanup_is_safe(query_name: str | None, active_queries) -> bool:
    cleaned = clean_query_name(str(query_name)) if query_name else ""
    if not cleaned:
        return False
    for query in active_queries:
        other_name = ""
        try:
            other_name = query.get("name") or query.get("id") or ""
        except Exception:
            continue
        if other_name and clean_query_name(str(other_name)) == cleaned:
            return False
    return True


class _OtelStreamingListener(_StreamingQueryListenerBase):  # ty: ignore[unsupported-base]
    def __init__(
        self,
        spark_session,
        *,
        emit_logs: bool,
        emit_spans: bool,
        emit_metrics: bool = True,
        otel_logger=None,
        meter=None,
        tracer=None,
        metrics_recorder=None,
    ):
        self._streaming_enabled = _conf_bool(spark_session, "spark.otel.streaming.enabled", default=True)
        self._emit_logs = emit_logs and _conf_bool(spark_session, "spark.otel.logs.enabled", default=True)
        self._emit_metrics = emit_metrics and _conf_bool(spark_session, "spark.otel.metrics.enabled", default=True)
        self._emit_spans = emit_spans and _conf_bool(spark_session, "spark.otel.traces.enabled", default=True)
        self._spark_session = spark_session
        self._active_queries: dict[str, dict[str, Any]] = {}
        self._query_timestamps: dict[str, float] = {}
        self._queries_lock = threading.Lock()
        self._log_emitter = _StreamingLogEmitter(otel_logger or _get_otel_logger()) if self._emit_logs else None
        self._metrics_recorder = (
            metrics_recorder
            if metrics_recorder is not None
            else _StreamingMetricsRecorder(meter or _get_otel_meter()) if self._emit_metrics else None
        )
        self._tracer = tracer or _get_otel_tracer()

    def _cleanup_stale_queries(self, max_age_seconds: int = 3600) -> None:
        """Remove entries from _active_queries older than *max_age_seconds*.

        Must be called while holding ``self._queries_lock``.
        """
        now = time.monotonic()
        stale = [
            run_id
            for run_id, ts in self._query_timestamps.items()
            if (now - ts) > max_age_seconds
        ]
        active_run_ids = self._active_stream_run_ids()
        if active_run_ids:
            stale = [run_id for run_id in stale if run_id not in active_run_ids]
        for run_id in stale:
            self._active_queries.pop(run_id, None)
            self._query_timestamps.pop(run_id, None)
        if stale:
            logger.warning("Cleaned up %d stale streaming query entries", len(stale))

    def _active_stream_run_ids(self) -> set[str]:
        try:
            streams = getattr(self._spark_session, "streams", None)
            active_queries = getattr(streams, "active", ())
        except Exception:
            return set()
        run_ids: set[str] = set()
        for query in active_queries or ():
            run_id = _value(query, "runId", None) or _value(query, "run_id", None)
            if run_id:
                run_ids.add(str(run_id))
        return run_ids

    def onQueryStarted(self, event) -> None:
        if not self._streaming_enabled:
            return
        run_id = str(_value(event, "runId", ""))
        with self._queries_lock:
            if run_id in self._active_queries:
                logger.warning(
                    "Duplicate run_id detected in onQueryStarted: %s — overwriting existing entry",
                    run_id,
                )
            self._active_queries[run_id] = {
                "id": str(_value(event, "id", "")),
                "name": _value(event, "name"),
            }
            self._query_timestamps[run_id] = time.monotonic()
        if self._log_emitter is not None:
            self._log_emitter.emit_query_started(event)

    def onQueryProgress(self, event) -> None:
        if not self._streaming_enabled:
            return
        progress = _safe_parse_progress(event)
        with self._queries_lock:
            self._cleanup_stale_queries()
            # Refresh timestamp for any known query
            run_id = str(
                _value(event, "runId", None)
                or _value(event, "run_id", None)
                or _value(progress, "runId", None)
                or _value(progress, "run_id", "")
            )
            if run_id in self._query_timestamps:
                self._query_timestamps[run_id] = time.monotonic()
        if self._log_emitter is not None:
            self._log_emitter.emit_query_progress(progress)
        if self._metrics_recorder is not None:
            self._metrics_recorder.record(progress)
        if self._emit_spans:
            _emit_batch_span(self._tracer, progress)

    def onQueryIdle(self, event) -> None:
        if not self._streaming_enabled or self._log_emitter is None:
            return
        self._log_emitter.emit_query_idle(event)

    def onQueryTerminated(self, event) -> None:
        if not self._streaming_enabled:
            return
        run_id = str(_value(event, "runId", ""))
        query_id = str(_value(event, "id", ""))
        with self._queries_lock:
            query_info = self._active_queries.pop(run_id, {})
            self._query_timestamps.pop(run_id, None)
            query_name = query_info.get("name") or query_info.get("id")
            query_name_match_safe = _query_name_cleanup_is_safe(query_name, self._active_queries.values())
        if self._metrics_recorder is not None:
            self._metrics_recorder.discard_query(
                query_id=query_id,
                run_id=run_id,
                query_name=query_name,
                query_name_match_safe=query_name_match_safe,
            )
        try:
            from pyspark_otel.readstream import discard_readstream_options_for_query
            discard_readstream_options_for_query(query_id=query_id, run_id=run_id)
        except Exception:
            pass
        if self._log_emitter is not None:
            self._log_emitter.emit_query_terminated(event)
        exception = _value(event, "exception")
        if self._emit_spans and exception:
            span_query_name = query_name or str(_value(event, "id", ""))
            _emit_error_span(self._tracer, span_query_name, event)
