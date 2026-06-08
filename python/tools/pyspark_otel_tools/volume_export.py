"""Volume-backed exporters for logs, traces, and metrics.

These exporters write newline-delimited JSON files into a writable
directory such as a Databricks Unity Catalog Volume mounted at
``/Volumes/<catalog>/<schema>/<volume>``.

The implementation is intentionally simple:

- one file per export call
- atomic temp-file + rename writes
- JSON-serializable default formatters with custom formatter hooks

They can also be used with any writable local directory for testing.
"""

from __future__ import annotations

import importlib
import json
import logging
import os
import threading
import uuid
from collections.abc import Callable
from dataclasses import fields, is_dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING, Any

from opentelemetry import trace
from opentelemetry.sdk.metrics.export import (
    AggregationTemporality,
    MetricExporter,
    MetricExportResult,
    MetricsData,
)
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from opentelemetry.sdk._logs import LogRecord, ReadableLogRecord
    from opentelemetry.sdk._logs.export import LogRecordExporter as LogExporter
    from opentelemetry.sdk._logs.export import LogRecordExportResult as LogExportResult
    from opentelemetry.sdk.trace import ReadableSpan
else:
    try:
        from opentelemetry.sdk._logs import LogRecord
    except ImportError:
        try:
            from opentelemetry.sdk._logs._internal import LogRecord
        except ImportError:
            from opentelemetry._logs import LogRecord

    try:
        from opentelemetry.sdk._logs import ReadableLogRecord
    except ImportError:
        try:
            from opentelemetry.sdk._logs._internal import ReadableLogRecord
        except ImportError:
            ReadableLogRecord = Any

    _log_export_mod = importlib.import_module("opentelemetry.sdk._logs.export")
    LogExporter = getattr(_log_export_mod, "LogExporter", None)
    LogExportResult = getattr(_log_export_mod, "LogExportResult", None)
    if LogExporter is None or LogExportResult is None:
        LogExporter = getattr(_log_export_mod, "LogRecordExporter", None)
        LogExportResult = getattr(_log_export_mod, "LogRecordExportResult", None)
    if LogExporter is None or LogExportResult is None:
        _log_export_mod = importlib.import_module("opentelemetry.sdk._logs._internal.export")
        LogExporter = getattr(_log_export_mod, "LogExporter")
        LogExportResult = getattr(_log_export_mod, "LogRecordExportResult")


JsonLineFormatter = Callable[[Any], Any]

_volume_lock = threading.Lock()
_python_logging_handler: logging.Handler | None = None


def _normalize_dir(path: str | os.PathLike[str] | None, *, param_name: str) -> Path:
    if path is None:
        raise ValueError(f"{param_name} must be provided")
    output_dir = Path(path).expanduser()
    if not output_dir.exists():
        raise FileNotFoundError(f"{param_name} does not exist: {output_dir}")
    if not output_dir.is_dir():
        raise NotADirectoryError(f"{param_name} is not a directory: {output_dir}")
    if not os.access(output_dir, os.W_OK):
        raise PermissionError(f"{param_name} is not writable: {output_dir}")
    return output_dir


def _hex_id(value: Any, width: int) -> str | None:
    if value in (None, "", 0, b""):
        return None
    if isinstance(value, int):
        return f"{value:0{width}x}"
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex().rjust(width, "0")[-width:]
    if hasattr(value, "hex"):
        try:
            encoded = value.hex()
            if isinstance(encoded, str):
                return encoded.rjust(width, "0")[-width:]
        except Exception:
            pass
    return str(value)


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex()
    if is_dataclass(value):
        return {field.name: _jsonable(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_jsonable(item) for item in value]
    if hasattr(value, "value") and isinstance(value.value, (str, int, float, bool)):
        return value.value
    return str(value)


def default_volume_log_formatter(record: LogRecord) -> dict[str, Any]:
    """Return a JSON-serializable representation of an OTel log record."""
    severity_number = getattr(record.severity_number, "value", record.severity_number)
    trace_flags = getattr(record.trace_flags, "value", record.trace_flags)
    resource = getattr(record, "resource", None)
    resource_attrs = getattr(resource, "attributes", None)
    return {
        "timestamp": record.timestamp,
        "observed_timestamp": record.observed_timestamp,
        "severity_text": record.severity_text,
        "severity_number": severity_number,
        "body": _jsonable(record.body),
        "attributes": _jsonable(dict(record.attributes) if record.attributes else {}),
        "trace_id": _hex_id(record.trace_id, 32),
        "span_id": _hex_id(record.span_id, 16),
        "trace_flags": trace_flags,
        "resource": _jsonable(dict(resource_attrs) if resource_attrs else {}),
    }


def default_python_log_formatter(record: logging.LogRecord) -> dict[str, Any]:
    """Return a JSON-serializable representation of a stdlib log record."""
    span_context = trace.get_current_span().get_span_context()
    trace_id = None
    span_id = None
    trace_flags = None
    if span_context is not None and getattr(span_context, "is_valid", False):
        trace_id = _hex_id(getattr(span_context, "trace_id", None), 32)
        span_id = _hex_id(getattr(span_context, "span_id", None), 16)
        trace_flags = getattr(getattr(span_context, "trace_flags", None), "value", None)

    return {
        "timestamp": int(record.created * 1_000_000_000),
        "observed_timestamp": int(record.created * 1_000_000_000),
        "severity_text": record.levelname,
        "severity_number": record.levelno,
        "body": record.getMessage(),
        "attributes": {
            "logger.name": record.name,
            "code.filepath": record.pathname,
            "code.function": record.funcName,
            "code.lineno": record.lineno,
            "process.pid": record.process,
            "thread.id": record.thread,
            "thread.name": record.threadName,
        },
        "trace_id": trace_id,
        "span_id": span_id,
        "trace_flags": trace_flags,
        "resource": {},
    }


def default_volume_trace_formatter(span: ReadableSpan) -> dict[str, Any]:
    """Return a JSON-serializable representation of an OTel span."""
    to_json = getattr(span, "to_json", None)
    if callable(to_json):
        try:
            payload = to_json()
            if isinstance(payload, str):
                return json.loads(payload)
            if isinstance(payload, dict):
                return payload
        except Exception:
            pass

    context = getattr(span, "context", None)
    parent = getattr(span, "parent", None)
    resource = getattr(span, "resource", None)
    status = getattr(span, "status", None)
    instrumentation_scope = getattr(span, "instrumentation_scope", None)
    return {
        "name": getattr(span, "name", ""),
        "trace_id": _hex_id(getattr(context, "trace_id", None), 32),
        "span_id": _hex_id(getattr(context, "span_id", None), 16),
        "parent_span_id": _hex_id(getattr(parent, "span_id", None), 16),
        "kind": getattr(getattr(span, "kind", None), "name", None),
        "start_time_unix_nano": getattr(span, "start_time", None),
        "end_time_unix_nano": getattr(span, "end_time", None),
        "attributes": _jsonable(dict(getattr(span, "attributes", {}) or {})),
        "events": _jsonable(list(getattr(span, "events", []) or [])),
        "links": _jsonable(list(getattr(span, "links", []) or [])),
        "status": _jsonable(status),
        "resource": _jsonable(dict(getattr(resource, "attributes", {}) or {})),
        "instrumentation_scope": _jsonable(instrumentation_scope),
    }


def default_volume_metric_formatter(metrics_data: MetricsData) -> dict[str, Any]:
    """Return a JSON-serializable representation of an OTel metrics payload."""
    return _jsonable(metrics_data)


class _VolumeWriter:
    def __init__(
        self,
        output_dir: str | os.PathLike[str],
        *,
        prefix: str,
        suffix: str = ".jsonl",
    ) -> None:
        self.output_dir = _normalize_dir(output_dir, param_name="output_dir")
        self.prefix = prefix
        self.suffix = suffix
        self._lock = threading.Lock()

    def write_lines(self, lines: list[str]) -> Path:
        filename = f"{self.prefix}-{uuid.uuid4().hex}{self.suffix}"
        final_path = self.output_dir / filename
        temp_path: str | None = None
        with self._lock:
            try:
                with NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    dir=self.output_dir,
                    prefix=f".{self.prefix}-",
                    suffix=".tmp",
                    delete=False,
                ) as handle:
                    temp_path = handle.name
                    handle.writelines(lines)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temp_path, final_path)
            except Exception:
                if temp_path:
                    try:
                        os.unlink(temp_path)
                    except FileNotFoundError:
                        pass
                raise
        return final_path


def _serialize_line(payload: Any) -> str:
    if isinstance(payload, str):
        return payload if payload.endswith("\n") else f"{payload}\n"
    return f"{json.dumps(_jsonable(payload), sort_keys=True)}\n"


class DatabricksVolumeLogExporter(LogExporter):
    """Write OTel log batches into JSONL files in a writable directory."""

    def __init__(
        self,
        log_dir: str | os.PathLike[str] | None,
        formatter: JsonLineFormatter = default_volume_log_formatter,
    ) -> None:
        self.log_dir = _normalize_dir(log_dir, param_name="log_dir")
        self.formatter = formatter
        self._writer = _VolumeWriter(self.log_dir, prefix="logs")

    def export(self, batch: Sequence[ReadableLogRecord]) -> LogExportResult:
        if not batch:
            return LogExportResult.SUCCESS
        try:
            lines = [_serialize_line(self.formatter(getattr(item, "log_record", item))) for item in batch]
            self._writer.write_lines(lines)
            return LogExportResult.SUCCESS
        except Exception:
            return LogExportResult.FAILURE

    def shutdown(self) -> None:
        return None


def create_databricks_volume_log_exporter(
    log_dir: str | os.PathLike[str] | None,
    formatter: JsonLineFormatter = default_volume_log_formatter,
) -> DatabricksVolumeLogExporter:
    """Compatibility helper mirroring the old repo's log exporter factory."""
    return DatabricksVolumeLogExporter(log_dir=log_dir, formatter=formatter)


class VolumeLogHandler(logging.Handler):
    """Stdlib logging handler that writes JSONL log records into a Volume directory."""

    def __init__(
        self,
        log_dir: str | os.PathLike[str],
        level: int = logging.INFO,
        formatter: JsonLineFormatter = default_python_log_formatter,
    ) -> None:
        super().__init__(level=level)
        self.log_dir = _normalize_dir(log_dir, param_name="log_dir")
        self._formatter_fn = formatter
        self._writer = _VolumeWriter(self.log_dir, prefix="logs")

    def emit(self, record: logging.LogRecord) -> None:
        try:
            line = _serialize_line(self._formatter_fn(record))
            self._writer.write_lines([line])
        except Exception:
            self.handleError(record)


def configure_volume_log_export(
    log_dir: str | os.PathLike[str],
    *,
    logger_name: str | None = None,
    level: int = logging.INFO,
    formatter: JsonLineFormatter = default_python_log_formatter,
) -> logging.Handler:
    """Attach a stdlib logging handler that writes to a Volume-backed directory.

    Example::

        import logging
        from pyspark_otel_tools.volume_export import configure_volume_log_export

        configure_volume_log_export("/Volumes/main/obs/logs")
        logging.info("hello from python logging")
    """
    global _python_logging_handler

    with _volume_lock:
        if _python_logging_handler is not None:
            _unconfigure_volume_log_export_locked()

        handler = VolumeLogHandler(log_dir=log_dir, level=level, formatter=formatter)
        target_logger = logging.getLogger(logger_name)
        target_logger.addHandler(handler)

        if target_logger.level == logging.NOTSET or target_logger.level > level:
            target_logger.setLevel(level)

        _python_logging_handler = handler
    return handler


def unconfigure_volume_log_export() -> None:
    """Remove the configured Volume log handler from any attached stdlib loggers."""
    with _volume_lock:
        _unconfigure_volume_log_export_locked()


def _unconfigure_volume_log_export_locked() -> None:
    """Inner implementation; caller must hold ``_volume_lock``."""
    global _python_logging_handler

    if _python_logging_handler is None:
        return

    from pyspark_otel._export_common import remove_logging_handler
    remove_logging_handler(_python_logging_handler)

    try:
        _python_logging_handler.close()
    except Exception:
        pass
    _python_logging_handler = None


class DatabricksVolumeTraceExporter(SpanExporter):
    """Write OTel span batches into JSONL files in a writable directory."""

    def __init__(
        self,
        trace_dir: str | os.PathLike[str],
        formatter: JsonLineFormatter = default_volume_trace_formatter,
    ) -> None:
        self.trace_dir = _normalize_dir(trace_dir, param_name="trace_dir")
        self.formatter = formatter
        self._writer = _VolumeWriter(self.trace_dir, prefix="traces")

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        if not spans:
            return SpanExportResult.SUCCESS
        try:
            lines = [_serialize_line(self.formatter(span)) for span in spans]
            self._writer.write_lines(lines)
            return SpanExportResult.SUCCESS
        except Exception:
            return SpanExportResult.FAILURE

    def shutdown(self) -> None:
        return None


class DatabricksVolumeMetricExporter(MetricExporter):
    """Write OTel metrics payloads into JSONL files in a writable directory."""

    def __init__(
        self,
        output_dir: str | os.PathLike[str],
        formatter: JsonLineFormatter = default_volume_metric_formatter,
    ) -> None:
        self.output_dir = _normalize_dir(output_dir, param_name="output_dir")
        self.formatter = formatter
        self._writer = _VolumeWriter(self.output_dir, prefix="metrics")

    def export(
        self,
        metrics_data: MetricsData,
        timeout_millis: float = 10_000,
        **kwargs: Any,
    ) -> MetricExportResult:
        del timeout_millis, kwargs
        try:
            line = _serialize_line(self.formatter(metrics_data))
            self._writer.write_lines([line])
            return MetricExportResult.SUCCESS
        except Exception:
            return MetricExportResult.FAILURE

    def shutdown(self, timeout_millis: float = 30_000, **kwargs: Any) -> None:
        del timeout_millis, kwargs
        return None

    def force_flush(self, timeout_millis: float = 10_000) -> bool:
        del timeout_millis
        return True

    def get_preferred_temporality(self) -> dict[type, AggregationTemporality]:
        return {}
