"""Capture ``spark.readStream`` reader options.

PySpark does not expose the original ``DataStreamReader`` options through
``StreamingQueryProgress``. This module records reader options at the Python
API boundary so streaming and SDP instrumentation can surface them as OTel
logs and, when directly correlated, query attributes. Sensitive-looking option
values are redacted before they are attached to telemetry.
"""

from __future__ import annotations

import functools
import importlib
import logging
import re
import threading
import time
import weakref
from collections.abc import Mapping
from typing import Any

from pyspark_otel._patching import patch_method, restore_originals
from pyspark_otel.telemetry_policy import (
    REDACTED_VALUE,
    TelemetryPolicy,
    is_sensitive_telemetry_key,
    sanitize_telemetry_value,
    should_emit_telemetry_attribute,
    telemetry_policy_from_config,
)

logger = logging.getLogger("pyspark.otel.readstream")

try:
    from opentelemetry._logs import SeverityNumber
except Exception:  # pragma: no cover - depends on optional logs package shape
    class SeverityNumber:
        INFO = None


_REDACTED_OPTION_VALUE = REDACTED_VALUE
_SAFE_READER_OPTION_KEYS = frozenset(
    {
        "ignore.changes",
        "ignore.deletes",
        "max.bytes.per.trigger",
        "max.files.per.trigger",
        "max.offsets.per.trigger",
        "read.change.feed",
        "skip.change.commits",
        "starting.timestamp",
        "starting.version",
        "with.event.time.order",
    }
)
_SAFE_READER_OPTION_PREFIXES = ("cloud.files.",)
_QUERYABLE_OPTION_KEYS = {
    "cloudfilesformat",
    "format",
    "maxbytespertrigger",
    "maxfilespertrigger",
    "rowspersecond",
    "skipchangecommits",
}


class _ReadStreamState:
    __slots__ = (
        "lock",
        "patched",
        "originals",
        "otel_logger",
        "policy",
        "query_sources_by_id",
        "query_sources_by_run_id",
        "reader_states",
        "object_sources",
    )

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.patched = False
        self.originals: list[tuple[Any, str, Any]] = []
        self.otel_logger = None
        self.policy = TelemetryPolicy()
        self.query_sources_by_id: dict[str, tuple[dict[str, Any], ...]] = {}
        self.query_sources_by_run_id: dict[str, tuple[dict[str, Any], ...]] = {}
        self.reader_states: weakref.WeakKeyDictionary[Any, dict[str, Any]] = weakref.WeakKeyDictionary()
        self.object_sources: weakref.WeakKeyDictionary[Any, tuple[dict[str, Any], ...]] = weakref.WeakKeyDictionary()


_state = _ReadStreamState()


def instrument_readstream_options(*, otel_logger=None, spark_session=None) -> None:
    """Patch PySpark stream reader/writer classes to capture safe read options."""
    with _state.lock:
        _state.otel_logger = otel_logger
        _state.policy = telemetry_policy_from_config(spark_session)

        patched_any = _state.patched
        if not _state.patched:
            for module_name in (
                "pyspark.sql.streaming.readwriter",
                "pyspark.sql.connect.streaming.readwriter",
            ):
                try:
                    module = importlib.import_module(module_name)
                    reader_cls = getattr(module, "DataStreamReader", None)
                    writer_cls = getattr(module, "DataStreamWriter", None)
                except Exception:
                    continue
                if reader_cls is not None:
                    _patch_reader(reader_cls)
                    patched_any = True
                if writer_cls is not None:
                    _patch_writer(writer_cls)
                    patched_any = True

        if spark_session is not None:
            patched_any = _patch_session_readstream(spark_session) or patched_any

        _state.patched = patched_any


def uninstrument_readstream_options() -> None:
    """Restore patched stream reader/writer methods and clear captured state."""
    with _state.lock:
        restore_originals(_state.originals, ignore_errors=True)
        _state.patched = False
        _state.otel_logger = None
        _state.policy = TelemetryPolicy()
        _state.query_sources_by_id.clear()
        _state.query_sources_by_run_id.clear()
        _state.reader_states = weakref.WeakKeyDictionary()
        _state.object_sources = weakref.WeakKeyDictionary()


def readstream_attributes_for_progress(progress) -> dict[str, Any]:
    """Return query-correlated reader option attributes for a progress event."""
    query_id = _str_value(_value(progress, "id"))
    run_id = _str_value(_value(progress, "runId"))
    sources = _sources_for_query(query_id=query_id, run_id=run_id)
    if not sources:
        return {}

    attrs: dict[str, Any] = {}
    for idx, source in enumerate(sources):
        prefix = f"spark.streaming.source.{idx}.reader"
        _set_attr(attrs, f"{prefix}.method", source.get("method"))
        _set_attr(attrs, f"{prefix}.format", source.get("format"))
        _set_attr(attrs, f"{prefix}.table", source.get("table"))
        _set_attr(attrs, f"{prefix}.path", source.get("path"))
        for option_key, option_value in source.get("options", {}).items():
            if _should_emit_option_attribute(option_key):
                _set_attr(attrs, f"{prefix}.option.{option_key}", option_value)
    return attrs


def discard_readstream_options_for_query(*, query_id: str = "", run_id: str = "") -> None:
    """Remove cached source metadata for a terminated streaming query."""
    with _state.lock:
        if query_id:
            _state.query_sources_by_id.pop(str(query_id), None)
        if run_id:
            _state.query_sources_by_run_id.pop(str(run_id), None)


def _patch_reader(reader_cls) -> None:
    _patch_reader_method(reader_cls, "format", _wrap_reader_format)
    _patch_reader_method(reader_cls, "option", _wrap_reader_option)
    _patch_reader_method(reader_cls, "options", _wrap_reader_options)
    for method_name in ("load", "table", "json", "parquet", "orc", "text", "csv"):
        _patch_reader_method(reader_cls, method_name, _wrap_reader_terminal(method_name))


def _patch_writer(writer_cls) -> None:
    for method_name in ("start", "toTable"):
        patch_method(
            writer_cls,
            method_name,
            _wrap_writer_terminal,
            marker="_pyspark_otel_readstream_patched",
            originals=_state.originals,
        )


def _patch_session_readstream(spark_session) -> bool:
    try:
        reader = getattr(spark_session, "readStream", None)
    except Exception:
        return False
    reader_cls = reader.__class__ if reader is not None else None
    if reader_cls is None:
        return False

    before = len(_state.originals)
    _patch_reader(reader_cls)
    return len(_state.originals) > before


def _patch_reader_method(reader_cls, method_name: str, wrapper_factory) -> None:
    patch_method(
        reader_cls,
        method_name,
        wrapper_factory,
        marker="_pyspark_otel_readstream_patched",
        originals=_state.originals,
    )


def _wrap_reader_format(original):
    @functools.wraps(original)
    def wrapped(self, source, *args, **kwargs):
        result = original(self, source, *args, **kwargs)
        _reader_state(result or self)["format"] = _str_value(source)
        return result

    return wrapped


def _wrap_reader_option(original):
    @functools.wraps(original)
    def wrapped(self, key, value, *args, **kwargs):
        result = original(self, key, value, *args, **kwargs)
        _record_reader_option(result or self, key, value)
        return result

    return wrapped


def _wrap_reader_options(original):
    @functools.wraps(original)
    def wrapped(self, **options):
        result = original(self, **options)
        target = result or self
        for key, value in options.items():
            _record_reader_option(target, key, value)
        return result

    return wrapped


def _wrap_reader_terminal(method_name: str):
    def factory(original):
        @functools.wraps(original)
        def wrapped(self, *args, **kwargs):
            df = original(self, *args, **kwargs)
            source = _source_metadata(self, method_name, args, kwargs)
            _attach_source_to_dataframe(df, source)
            _emit_readstream_source_log(source)
            return df

        return wrapped

    return factory


def _wrap_writer_terminal(original):
    @functools.wraps(original)
    def wrapped(self, *args, **kwargs):
        query = original(self, *args, **kwargs)
        _register_query_sources(query, self)
        return query

    return wrapped


def _reader_state(reader) -> dict[str, Any]:
    state = getattr(reader, "_pyspark_otel_readstream_state", None)
    if not isinstance(state, dict):
        state = _weak_reader_state(reader)
    if not isinstance(state, dict):
        state = {"format": None, "options": {}}
        try:
            setattr(reader, "_pyspark_otel_readstream_state", state)
        except Exception:
            if _set_weak_reader_state(reader, state):
                return state
            logger.debug("Could not persist readStream reader state", exc_info=True)
    return state


def _weak_reader_state(reader) -> dict[str, Any] | None:
    try:
        with _state.lock:
            return _state.reader_states.get(reader)
    except TypeError:
        return None


def _set_weak_reader_state(reader, state: dict[str, Any]) -> bool:
    try:
        with _state.lock:
            _state.reader_states[reader] = state
        return True
    except TypeError:
        return False


def _record_reader_option(reader, key, value) -> None:
    option_key = _option_key_to_str(key)
    if not _should_capture_reader_option(option_key):
        return
    _reader_state(reader).setdefault("options", {})[option_key] = _safe_option_value(
        option_key,
        value,
    )


def _source_metadata(reader, method_name: str, args: tuple[Any, ...], kwargs: Mapping[str, Any]) -> dict[str, Any]:
    state = _reader_state(reader)
    source: dict[str, Any] = {
        "method": method_name,
        "format": state.get("format"),
        "options": dict(state.get("options") or {}),
    }
    if method_name == "table":
        table_name = args[0] if args else kwargs.get("tableName")
        source["table"] = _str_value(table_name)
    elif method_name == "load":
        path = args[0] if args else kwargs.get("path")
        _set_safe_path(source, "path", path)
    elif method_name in ("json", "parquet", "orc", "text", "csv"):
        path = args[0] if args else kwargs.get("path")
        _set_safe_path(source, "path", path)
        source["format"] = source.get("format") or method_name
    return source


def _attach_source_to_dataframe(df, source: dict[str, Any]) -> None:
    if df is None:
        return
    _attach_source_to_object(df, source)
    plan = getattr(df, "_plan", None)
    if plan is not None:
        _attach_source_to_object(plan, source)


def _attach_source_to_object(obj, source: dict[str, Any]) -> None:
    if obj is None:
        return
    try:
        existing = list(getattr(obj, "_pyspark_otel_readstream_sources", ()))
        existing.append(dict(source))
        setattr(obj, "_pyspark_otel_readstream_sources", tuple(existing))
    except Exception:
        if not _attach_source_to_weak_object(obj, source):
            logger.debug("Could not persist readStream source metadata", exc_info=True)


def _attach_source_to_weak_object(obj, source: dict[str, Any]) -> bool:
    try:
        with _state.lock:
            existing = list(_state.object_sources.get(obj, ()))
            existing.append(dict(source))
            _state.object_sources[obj] = tuple(existing)
        return True
    except TypeError:
        return False


def _sources_for_object(obj) -> tuple[dict[str, Any], ...]:
    try:
        sources = getattr(obj, "_pyspark_otel_readstream_sources", ())
    except Exception:
        sources = ()
    if not isinstance(sources, tuple):
        sources = ()
    if sources:
        return sources
    try:
        with _state.lock:
            return _state.object_sources.get(obj, ())
    except TypeError:
        return ()


def _register_query_sources(query, writer) -> None:
    sources = _sources_for_writer(writer)
    if not sources:
        return
    query_id = _str_value(_value(query, "id"))
    run_id = _str_value(_value(query, "runId"))
    with _state.lock:
        if query_id:
            _state.query_sources_by_id[query_id] = sources
        if run_id:
            _state.query_sources_by_run_id[run_id] = sources


def _sources_for_writer(writer) -> tuple[dict[str, Any], ...]:
    # Classic PySpark DataStreamWriter keeps the source DataFrame as _df.
    sources = _sources_for_object(getattr(writer, "_df", None))
    if sources:
        return sources

    # Spark Connect DataStreamWriter wraps the source LogicalPlan in
    # WriteStreamOperation._child.
    write_stream = getattr(writer, "_write_stream", None)
    sources = _sources_for_object(getattr(write_stream, "_child", None))
    if sources:
        return sources
    return ()


def _sources_for_query(*, query_id: str = "", run_id: str = "") -> tuple[dict[str, Any], ...]:
    with _state.lock:
        if query_id and query_id in _state.query_sources_by_id:
            return _state.query_sources_by_id[query_id]
        if run_id and run_id in _state.query_sources_by_run_id:
            return _state.query_sources_by_run_id[run_id]
    return ()


def _emit_readstream_source_log(source: dict[str, Any]) -> None:
    otel_logger = _state.otel_logger
    if otel_logger is None:
        return

    attrs: dict[str, Any] = {}
    _set_attr(attrs, "spark.read_stream.reader.method", source.get("method"))
    _set_attr(attrs, "spark.read_stream.reader.format", source.get("format"))
    _set_attr(attrs, "spark.read_stream.reader.table", source.get("table"))
    _set_attr(attrs, "spark.read_stream.reader.path", source.get("path"))
    for option_key, option_value in source.get("options", {}).items():
        if _should_emit_option_attribute(option_key):
            _set_attr(attrs, f"spark.read_stream.reader.option.{option_key}", option_value)

    try:
        otel_logger.emit(
            body=_jsonish_source(source),
            severity_number=SeverityNumber.INFO,
            severity_text="INFO",
            attributes=attrs,
            event_name="spark.read_stream.source",
            timestamp=time.time_ns(),
        )
    except Exception:
        logger.debug("readStream source emit failed", exc_info=True)


def _jsonish_source(source: dict[str, Any]) -> str:
    parts = [f"method={source.get('method') or ''}"]
    if source.get("table"):
        parts.append(f"table={source['table']}")
    if source.get("path"):
        parts.append(f"path={source['path']}")
    if source.get("format"):
        parts.append(f"format={source['format']}")
    for option_key, option_value in source.get("options", {}).items():
        parts.append(f"{option_key}={option_value}")
    return " ".join(parts)


def _option_key_to_str(key) -> str:
    if key is None:
        return ""
    return str(key)


def _should_emit_option_attribute(key: str) -> bool:
    if _is_sensitive_option_key(key):
        return False
    lookup = "".join(ch for ch in str(key).lower() if ch.isalnum())
    return lookup in _QUERYABLE_OPTION_KEYS


def _safe_option_value(key: str, value) -> str:
    return str(
        sanitize_telemetry_value(
            key,
            _option_to_str(value),
            policy=_state.policy,
        )
    )


def _is_sensitive_option_key(key: str) -> bool:
    return is_sensitive_telemetry_key(key)


def _should_capture_reader_option(key: str) -> bool:
    if not key or _is_sensitive_option_key(key):
        return False
    normalized = _normalized_option_key(key)
    return normalized in _SAFE_READER_OPTION_KEYS or any(
        normalized.startswith(prefix) for prefix in _SAFE_READER_OPTION_PREFIXES
    )


def _normalized_option_key(key: str) -> str:
    normalized = re.sub(r"([a-z0-9])([A-Z])", r"\1.\2", str(key).strip())
    normalized = normalized.replace("_", ".").replace("-", ".").replace(" ", ".")
    normalized = re.sub(r"\.+", ".", normalized)
    return normalized.lower()


def _option_to_str(value) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return ""
    return str(value)


def _set_attr(attrs: dict[str, Any], key: str, value) -> None:
    if value is None:
        return
    attrs[key] = value


def _set_safe_path(source: dict[str, Any], key: str, value) -> None:
    if not should_emit_telemetry_attribute("spark.read_stream.reader.path", policy=_state.policy):
        return
    source[key] = sanitize_telemetry_value(
        "spark.read_stream.reader.path",
        _str_value(value),
        policy=_state.policy,
    )


def _value(obj, name: str, default=None):
    if isinstance(obj, Mapping):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _str_value(value) -> str:
    if value is None:
        return ""
    return str(value)
