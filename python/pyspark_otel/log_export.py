"""Bridge Python logging to OTLP log export."""

from __future__ import annotations

import atexit
import logging
import os
import signal
import sys
import threading
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from pyspark_otel._instrument_options import resolve_validation_mode
from pyspark_otel._module_state import ModuleProviderState

if TYPE_CHECKING:
    from pyspark_otel.config import OtelConfig, OtelHandle

logger = logging.getLogger("pyspark.otel.log_export")

_lock = threading.Lock()
_handler: logging.Handler | None = None
_failure_handler: logging.Handler | None = None
_failure_hooks = None
_logger_provider = None
_INTERNAL_LOGGER_PREFIXES = (
    "opentelemetry.exporter",
    "opentelemetry.sdk",
    "pyspark.otel",
)

_logger_state = ModuleProviderState(globals(), "_logger_provider")
_current_logger_provider = _logger_state.current
_set_logger_provider = _logger_state.set

_FAILURE_LOG_DIR_CONF_KEY = "spark.otel.logs.failure.path"
_FAILURE_MIN_LEVEL_CONF_KEY = "spark.otel.logs.failure.min_level"
_FAILURE_LOG_DIR_ENV_KEY = "PYSPARK_OTEL_FAILURE_LOG_DIR"
_FAILURE_MIN_LEVEL_ENV_KEY = "PYSPARK_OTEL_FAILURE_MIN_LEVEL"
_DEFAULT_LOGGER_NAME = "pyspark.otel"


def _logger_name_matches(name: str, prefix: str) -> bool:
    return name == prefix or name.startswith(prefix + ".")


class _ExportedLogFilter(logging.Filter):
    """Keep internal library/exporter noise local unless explicitly targeted."""

    def __init__(self, *, allowed_logger_name: str | None = None):
        super().__init__()
        self._allowed_logger_name = str(allowed_logger_name or "").strip()

    def filter(self, record: logging.LogRecord) -> bool:
        logger_name = str(getattr(record, "name", "") or "").strip()
        if not logger_name:
            return True
        if self._allowed_logger_name and _logger_name_matches(logger_name, self._allowed_logger_name):
            return True
        if logger_name == _DEFAULT_LOGGER_NAME:
            return True
        return not any(_logger_name_matches(logger_name, prefix) for prefix in _INTERNAL_LOGGER_PREFIXES)


class _MinLevelFilter(logging.Filter):
    def __init__(self, min_level: int):
        super().__init__()
        self._min_level = int(min_level)

    def filter(self, record: logging.LogRecord) -> bool:
        return int(record.levelno) >= self._min_level


def _otel_severity_floor(logging_level: int) -> int:
    if logging_level >= logging.CRITICAL:
        return 21
    if logging_level >= logging.ERROR:
        return 17
    if logging_level >= logging.WARNING:
        return 13
    if logging_level >= logging.INFO:
        return 9
    if logging_level >= logging.DEBUG:
        return 5
    return 1


def _readable_log_severity(record: Any) -> int | None:
    log_record = getattr(record, "log_record", record)
    severity = getattr(log_record, "severity_number", None)
    if severity is not None:
        try:
            return int(getattr(severity, "value", severity))
        except (TypeError, ValueError):
            pass
    levelno = getattr(log_record, "levelno", None)
    if levelno is not None:
        try:
            return _otel_severity_floor(int(levelno))
        except (TypeError, ValueError):
            return None
    return None


class _LevelFilteredLogExporter:
    """Forward only records in the configured severity range to a wrapped exporter."""

    def __init__(
        self,
        exporter,
        *,
        min_severity: int | None = None,
        max_severity: int | None = None,
        empty_result=None,
    ) -> None:
        self._exporter = exporter
        self._min_severity = min_severity
        self._max_severity = max_severity
        self._empty_result = empty_result
        self._local = threading.local()

    def export(self, batch):
        if getattr(self._local, "exporting", False):
            return self._empty_result
        filtered = [record for record in batch if self._includes(record)]
        if not filtered:
            return self._empty_result
        self._local.exporting = True
        try:
            return self._exporter.export(filtered)
        finally:
            self._local.exporting = False

    def _includes(self, record) -> bool:
        severity = _readable_log_severity(record)
        if severity is None:
            return self._min_severity is None
        if self._min_severity is not None and severity < self._min_severity:
            return False
        if self._max_severity is not None and severity > self._max_severity:
            return False
        return True

    def shutdown(self, *args, **kwargs):
        return self._exporter.shutdown(*args, **kwargs)

    def force_flush(self, *args, **kwargs):
        force_flush = getattr(self._exporter, "force_flush", None)
        if callable(force_flush):
            return force_flush(*args, **kwargs)
        return True


class _FailureHooks:
    """Best-effort process hooks that log failures and flush the OTel logger provider."""

    def __init__(self, *, provider, logger_name: str | None, timeout_millis: int = 5000):
        self._provider = provider
        self._logger_name = logger_name
        self._timeout_millis = int(timeout_millis)
        self._lock = threading.RLock()
        self._emitting = False
        self._old_sys_excepthook = None
        self._old_threading_excepthook = None
        self._old_unraisablehook = None
        self._old_signal_handlers: dict[int, Any] = {}
        self._atexit_registered = False

    def install(self) -> None:
        self._old_sys_excepthook = sys.excepthook
        sys.excepthook = self._handle_sys_excepthook

        self._old_threading_excepthook = getattr(threading, "excepthook", None)
        if self._old_threading_excepthook is not None:
            threading.excepthook = self._handle_threading_excepthook

        self._old_unraisablehook = getattr(sys, "unraisablehook", None)
        if self._old_unraisablehook is not None:
            sys.unraisablehook = self._handle_unraisablehook

        for sig in (getattr(signal, "SIGTERM", None), getattr(signal, "SIGINT", None)):
            if sig is None:
                continue
            try:
                self._old_signal_handlers[int(sig)] = signal.getsignal(sig)
                signal.signal(sig, self._handle_signal)
            except (OSError, RuntimeError, ValueError):
                continue

        atexit.register(self._flush)
        self._atexit_registered = True

    def uninstall(self) -> None:
        if self._old_sys_excepthook is not None and self._installed_method(sys.excepthook, "_handle_sys_excepthook"):
            sys.excepthook = self._old_sys_excepthook

        if (
            self._old_threading_excepthook is not None
            and self._installed_method(getattr(threading, "excepthook", None), "_handle_threading_excepthook")
        ):
            threading.excepthook = self._old_threading_excepthook

        if (
            self._old_unraisablehook is not None
            and self._installed_method(getattr(sys, "unraisablehook", None), "_handle_unraisablehook")
        ):
            sys.unraisablehook = self._old_unraisablehook

        for signum, old_handler in self._old_signal_handlers.items():
            try:
                if self._installed_method(signal.getsignal(signum), "_handle_signal"):
                    signal.signal(signum, old_handler)
            except (OSError, RuntimeError, ValueError):
                continue
        self._old_signal_handlers.clear()

        if self._atexit_registered:
            try:
                atexit.unregister(self._flush)
            except Exception:
                pass
            self._atexit_registered = False

    def _installed_method(self, candidate, method_name: str) -> bool:
        return (
            getattr(candidate, "__self__", None) is self
            and getattr(getattr(candidate, "__func__", None), "__name__", "") == method_name
        )

    def _target_logger(self) -> logging.Logger:
        return logging.getLogger(self._logger_name)

    def _emit(self, message: str, *args, exc_info=None) -> None:
        with self._lock:
            if self._emitting:
                return
            self._emitting = True
            try:
                self._target_logger().critical(message, *args, exc_info=exc_info)
            except Exception:
                pass
            finally:
                self._emitting = False

    def _flush(self) -> None:
        provider = self._provider
        if provider is None or not hasattr(provider, "force_flush"):
            return
        try:
            provider.force_flush(timeout_millis=self._timeout_millis)
        except TypeError:
            try:
                provider.force_flush()
            except Exception:
                pass
        except Exception:
            pass

    def _handle_sys_excepthook(self, exc_type, exc_value, exc_traceback) -> None:
        self._emit("Unhandled Python exception", exc_info=(exc_type, exc_value, exc_traceback))
        self._flush()
        if self._old_sys_excepthook is not None:
            self._old_sys_excepthook(exc_type, exc_value, exc_traceback)

    def _handle_threading_excepthook(self, args) -> None:
        thread_name = getattr(getattr(args, "thread", None), "name", "unknown")
        self._emit(
            "Unhandled Python thread exception: %s",
            thread_name,
            exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
        )
        self._flush()
        if self._old_threading_excepthook is not None:
            self._old_threading_excepthook(args)

    def _handle_unraisablehook(self, args) -> None:
        self._emit(
            "Unraisable Python exception",
            exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
        )
        self._flush()
        if self._old_unraisablehook is not None:
            self._old_unraisablehook(args)

    def _handle_signal(self, signum, frame) -> None:
        self._emit("Received process signal before shutdown: %s", signum)
        self._flush()
        old_handler = self._old_signal_handlers.get(int(signum))
        if callable(old_handler):
            old_handler(signum, frame)
        elif old_handler == signal.SIG_DFL:
            signal.signal(signum, signal.SIG_DFL)
            os.kill(os.getpid(), signum)


def _conf_value(spark_session, key: str) -> str:
    if spark_session is None:
        return ""
    try:
        value = spark_session.conf.get(key)
    except Exception:
        return ""
    return str(value or "").strip()


def _resolve_level(value: int | str | None, *, default: int) -> int:
    if value is None or value == "":
        return int(default)
    if isinstance(value, int):
        return int(value)
    clean = str(value).strip()
    if clean.isdigit():
        return int(clean)
    resolved = getattr(logging, clean.upper(), None)
    if isinstance(resolved, int):
        return resolved
    raise ValueError(f"Unsupported log level {value!r}")


def _resolve_failure_log_dir(spark_session, explicit: str | os.PathLike[str] | None) -> str:
    if explicit is not None:
        return str(explicit).strip()
    return _conf_value(spark_session, _FAILURE_LOG_DIR_CONF_KEY) or os.getenv(_FAILURE_LOG_DIR_ENV_KEY, "").strip()


def _resolve_failure_min_level(spark_session, explicit: int | str | None) -> int:
    raw = explicit
    if raw is None:
        raw = _conf_value(spark_session, _FAILURE_MIN_LEVEL_CONF_KEY) or os.getenv(
            _FAILURE_MIN_LEVEL_ENV_KEY, ""
        ).strip()
    return _resolve_level(raw, default=logging.ERROR)


def _failure_sync_timeout(timeout: float | None) -> float:
    if timeout is None:
        return 5.0
    try:
        return max(0.0, min(float(timeout), 5.0))
    except (TypeError, ValueError):
        return 5.0


def _resource_formatter(resource_attrs):
    from pyspark_otel.volume_export import default_volume_log_formatter

    attrs = dict(resource_attrs or {})

    def _format(record: logging.LogRecord) -> dict[str, Any]:
        payload = default_volume_log_formatter(record)
        payload["resource"] = dict(attrs)
        return payload

    return _format


def _cleanup_log_bindings(handler, failure_handler, failure_hooks) -> None:
    from pyspark_otel._export_common import remove_logging_handler

    if failure_hooks is not None:
        try:
            failure_hooks.uninstall()
        except Exception:
            pass

    if failure_handler is not None:
        remove_logging_handler(failure_handler)
        try:
            failure_handler.close()
        except Exception:
            pass

    if handler is not None:
        remove_logging_handler(handler)


@dataclass
class _LogBindings:
    handler: logging.Handler | None = None
    failure_handler: logging.Handler | None = None
    failure_hooks: Any = None

    def cleanup(self) -> None:
        _cleanup_log_bindings(self.handler, self.failure_handler, self.failure_hooks)


def _bind_logging_handlers(
    provider,
    setup,
    *,
    level: int,
    resolved_logger_name: str | None,
    allowed_logger_name: str | None,
    resolved_failure_dir: str,
    resolved_failure_min_level: int,
) -> _LogBindings:
    from opentelemetry.sdk._logs import LoggingHandler

    from pyspark_otel.log_correlation import LogCorrelationFilter

    bindings = _LogBindings()
    resource_attrs = getattr(setup.resource, "attributes", {})
    target_logger = logging.getLogger(resolved_logger_name)
    try:
        bindings.handler = LoggingHandler(level=level, logger_provider=provider)
        bindings.handler.addFilter(LogCorrelationFilter(resource_attrs=resource_attrs))
        bindings.handler.addFilter(_ExportedLogFilter(allowed_logger_name=allowed_logger_name))

        if resolved_failure_dir:
            from pyspark_otel.volume_export import VolumeLogHandler

            bindings.failure_handler = VolumeLogHandler(
                resolved_failure_dir,
                level=resolved_failure_min_level,
                formatter_fn=_resource_formatter(resource_attrs),
            )
            bindings.failure_handler.addFilter(_MinLevelFilter(resolved_failure_min_level))
            bindings.failure_handler.addFilter(_ExportedLogFilter(allowed_logger_name=allowed_logger_name))
            target_logger.addHandler(bindings.failure_handler)

        target_logger.addHandler(bindings.handler)
        if target_logger.level == logging.NOTSET or target_logger.level > level:
            target_logger.setLevel(level)

        if resolved_failure_dir:
            bindings.failure_hooks = _FailureHooks(provider=provider, logger_name=resolved_logger_name)
            bindings.failure_hooks.install()
        return bindings
    except Exception:
        bindings.cleanup()
        raise


def _build_log_provider(
    setup,
    exporter,
    plan,
    *,
    resolved_failure_dir: str,
    resolved_failure_min_level: int,
    console: bool,
):
    from opentelemetry.sdk._logs import LoggerProvider
    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor, LogExportResult, SimpleLogRecordProcessor

    from pyspark_otel._export_common import build_otlp_exporter_from_plan, shutdown_exporter

    failure_exporter = None
    if resolved_failure_dir and exporter is not None and plan is not None:
        failure_plan = replace(plan, timeout=_failure_sync_timeout(plan.timeout))
        failure_exporter, _ = build_otlp_exporter_from_plan(failure_plan)
    provider = LoggerProvider(resource=setup.resource)
    if exporter is not None and resolved_failure_dir:
        min_severity = _otel_severity_floor(resolved_failure_min_level)
        try:
            provider.add_log_record_processor(
                BatchLogRecordProcessor(
                    _LevelFilteredLogExporter(
                        exporter,
                        max_severity=min_severity - 1,
                        empty_result=LogExportResult.SUCCESS,
                    )
                )
            )
            provider.add_log_record_processor(
                SimpleLogRecordProcessor(
                    _LevelFilteredLogExporter(
                        failure_exporter,
                        min_severity=min_severity,
                        empty_result=LogExportResult.SUCCESS,
                    )
                )
            )
        except Exception:
            shutdown_exporter(failure_exporter)
            raise
    elif exporter is not None:
        provider.add_log_record_processor(BatchLogRecordProcessor(exporter))
    if console:
        from pyspark_otel._console_export import build_console_log_exporter

        provider.add_log_record_processor(SimpleLogRecordProcessor(build_console_log_exporter()))
    return provider


def configure_log_export(
    spark_session=None,
    *,
    destination: str = "",
    logs_table: str = "otel_logs",
    create_tables: bool = True,
    validation: str = "off",
    config: OtelConfig | None = None,
    endpoint: str = "",
    profile: str = "",
    service_name: str = "spark",
    logger_name: str | None = None,
    level: int = logging.INFO,
    failure_log_dir: str | os.PathLike[str] | None = None,
    failure_min_level: int | str | None = None,
    console: bool = False,
) -> OtelHandle:
    """Attach a logging handler that exports records to the resolved OTLP target."""
    validation_probe, validation_raise = resolve_validation_mode(validation)
    return _configure_log_export(
        spark_session,
        destination=destination,
        logs_table=logs_table,
        create_tables=create_tables,
        validation_probe=validation_probe,
        raise_on_error=validation_raise,
        config=config,
        endpoint=endpoint,
        profile=profile,
        service_name=service_name,
        logger_name=logger_name,
        level=level,
        failure_log_dir=failure_log_dir,
        failure_min_level=failure_min_level,
        console=console,
    )


def _configure_log_export(
    spark_session=None,
    *,
    destination: str = "",
    logs_table: str = "otel_logs",
    create_tables: bool = True,
    validation_probe: bool = False,
    raise_on_error: bool = False,
    config: OtelConfig | None = None,
    endpoint: str = "",
    profile: str = "",
    service_name: str = "spark",
    logger_name: str | None = None,
    level: int = logging.INFO,
    failure_log_dir: str | os.PathLike[str] | None = None,
    failure_min_level: int | str | None = None,
    resource: Any = None,
    console: bool = False,
) -> OtelHandle:
    """Configure log export, optionally reusing a pre-built Resource."""
    global _handler, _failure_handler, _failure_hooks

    with _lock:
        previous_handler = _handler
        previous_failure_handler = _failure_handler
        previous_failure_hooks = _failure_hooks

        from pyspark_otel._export_common import (
            bind_global_logger_provider,
            unbind_global_logger_provider,
        )
        from pyspark_otel._signal_export import configure_signal_export_locked

        bindings = _LogBindings()
        resolved_failure_dir = _resolve_failure_log_dir(spark_session, failure_log_dir)
        resolved_failure_min_level = _resolve_failure_min_level(spark_session, failure_min_level)
        resolved_failure_hooks = bool(resolved_failure_dir)
        requested_logger_name = str(logger_name or "").strip()
        resolved_logger_name = requested_logger_name or None
        displayed_logger_name = requested_logger_name or "(root)"
        allowed_logger_name = requested_logger_name or None

        def _on_bound(provider, _setup, log_endpoint):
            nonlocal bindings
            bindings = _bind_logging_handlers(
                provider,
                _setup,
                level=level,
                resolved_logger_name=resolved_logger_name,
                allowed_logger_name=allowed_logger_name,
                resolved_failure_dir=resolved_failure_dir,
                resolved_failure_min_level=resolved_failure_min_level,
            )
            logger.info(
                "Log export configured: endpoint=%s protocol=%s logger=%s failure_dir=%s failure_hooks=%s",
                log_endpoint,
                _setup.protocol,
                displayed_logger_name,
                resolved_failure_dir or "(none)",
                resolved_failure_hooks,
            )
            return bindings.cleanup

        def _provider_factory(setup, exporter, plan):
            return _build_log_provider(
                setup,
                exporter,
                plan,
                resolved_failure_dir=resolved_failure_dir,
                resolved_failure_min_level=resolved_failure_min_level,
                console=console,
            )

        handle, _ = configure_signal_export_locked(
            spark_session=spark_session,
            signal="logs",
            current_provider=_current_logger_provider,
            set_provider=_set_logger_provider,
            config=config,
            destination=destination,
            table=logs_table,
            endpoint=endpoint,
            profile=profile,
            service_name=service_name,
            create_tables=create_tables,
            validation_probe=validation_probe,
            raise_on_error=raise_on_error,
            provider_factory=_provider_factory,
            bind_provider=bind_global_logger_provider,
            unbind_provider=unbind_global_logger_provider,
            handle_name="configure_log_export",
            close_callback=unconfigure_log_export,
            on_bound=_on_bound,
            resource=resource,
            console=console,
        )

        _cleanup_log_bindings(previous_handler, previous_failure_handler, previous_failure_hooks)
        _handler = bindings.handler
        _failure_handler = bindings.failure_handler
        _failure_hooks = bindings.failure_hooks

    return handle


def unconfigure_log_export() -> None:
    """Remove the OTLP log handler and shut down the LoggerProvider."""
    with _lock:
        _unconfigure_log_export_locked()


def _unconfigure_log_export_locked() -> None:
    """Inner implementation; caller must hold ``_lock``."""
    global _handler, _failure_handler, _failure_hooks, _logger_provider

    from pyspark_otel._export_common import remove_logging_handler, unbind_global_logger_provider
    from pyspark_otel._signal_export import unconfigure_signal_export_locked

    if _failure_hooks is not None:
        try:
            _failure_hooks.uninstall()
        except Exception:
            pass
        _failure_hooks = None

    if _failure_handler is not None:
        remove_logging_handler(_failure_handler)
        try:
            _failure_handler.close()
        except Exception:
            pass
        _failure_handler = None

    unconfigure_signal_export_locked(
        current_provider=_current_logger_provider,
        set_provider=_set_logger_provider,
        unbind_provider=unbind_global_logger_provider,
    )

    if _handler is not None:
        remove_logging_handler(_handler)
        _handler = None
