"""Volume-backed stdlib log export."""

from __future__ import annotations

import json
import logging
import os
import threading
import uuid
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

from opentelemetry import trace

_lock = threading.Lock()
_handler: logging.Handler | None = None


def _normalize_dir(path: str | os.PathLike[str] | None) -> Path:
    if path is None:
        raise ValueError("log_dir must be provided")
    output_dir = Path(path).expanduser()
    if not output_dir.exists():
        raise FileNotFoundError(f"log_dir does not exist: {output_dir}")
    if not output_dir.is_dir():
        raise NotADirectoryError(f"log_dir is not a directory: {output_dir}")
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


def default_volume_log_formatter(record: logging.LogRecord) -> dict[str, Any]:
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


class VolumeLogHandler(logging.Handler):
    """Stdlib handler that writes one JSONL file per log record."""

    def __init__(
        self,
        log_dir: str | os.PathLike[str],
        level: int = logging.INFO,
        formatter_fn=default_volume_log_formatter,
    ) -> None:
        super().__init__(level=level)
        self.log_dir = _normalize_dir(log_dir)
        self._formatter_fn = formatter_fn
        self._write_lock = threading.Lock()

    def emit(self, record: logging.LogRecord) -> None:
        temp_path: str | None = None
        final_path = self.log_dir / f"logs-{uuid.uuid4().hex}.jsonl"
        try:
            payload = self._formatter_fn(record)
            line = json.dumps(payload, sort_keys=True) + "\n"
            with self._write_lock:
                with NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    dir=self.log_dir,
                    prefix=".logs-",
                    suffix=".tmp",
                    delete=False,
                ) as handle:
                    temp_path = handle.name
                    handle.write(line)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temp_path, final_path)
        except Exception:
            if temp_path:
                try:
                    os.unlink(temp_path)
                except FileNotFoundError:
                    pass
            self.handleError(record)


def configure_volume_log_export(
    log_dir: str | os.PathLike[str],
    *,
    logger_name: str | None = None,
    level: int = logging.INFO,
    formatter=default_volume_log_formatter,
) -> logging.Handler:
    """Attach a stdlib logging handler that writes JSONL files to a UC Volume or local directory."""
    global _handler

    with _lock:
        if _handler is not None:
            _unconfigure_volume_log_export_locked()

        handler = VolumeLogHandler(log_dir, level=level, formatter_fn=formatter)
        target_logger = logging.getLogger(logger_name)
        target_logger.addHandler(handler)

        if target_logger.level == logging.NOTSET or target_logger.level > level:
            target_logger.setLevel(level)

        _handler = handler
        return handler


def unconfigure_volume_log_export() -> None:
    """Remove the configured Volume log handler."""
    with _lock:
        _unconfigure_volume_log_export_locked()


def _unconfigure_volume_log_export_locked() -> None:
    global _handler

    if _handler is None:
        return

    from pyspark_otel._export_common import remove_logging_handler

    remove_logging_handler(_handler)
    try:
        _handler.close()
    except Exception:
        pass
    _handler = None


__all__ = [
    "VolumeLogHandler",
    "configure_volume_log_export",
    "default_volume_log_formatter",
    "unconfigure_volume_log_export",
]
