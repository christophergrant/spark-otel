"""Structured Streaming event and attribute serialization helpers."""

from __future__ import annotations

import json
import logging
import math
import re
import time
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from pyspark_otel.telemetry_policy import sanitize_telemetry_attributes

logger = logging.getLogger("pyspark.otel.streaming")

try:
    import opentelemetry  # noqa: F401

    _HAS_OTEL = True
except ImportError:  # pragma: no cover - exercised in minimal environments
    _HAS_OTEL = False


def clean_query_name(raw_name: str) -> str:
    """Strip DLT materialization wrapper from streaming query names.

    DLT names queries like ``catalog.schema.__materialization_mat_<uuid>_flow_1``.
    This extracts ``catalog.schema.flow`` for cleaner span/log identity.
    The raw materialization name is intentionally not emitted as telemetry.
    """
    m = re.match(
        r"^((?:[^.]+\.){0,2})__materialization_mat_[0-9a-f_]+_(.+?)(?:_\d+)?$",
        raw_name,
    )
    if m:
        prefix, flow = m.group(1), m.group(2)
        return f"{prefix}{flow}"
    return raw_name


def _emit_batch_span(tracer, progress) -> None:
    if not _HAS_OTEL or tracer is None:
        return
    raw_name = _value(progress, "name") or _value(progress, "id") or "unknown"
    query_name = clean_query_name(str(raw_name))
    try:
        # Reconstruct real batch start/end from progress timestamp + batchDuration
        batch_start_ns = _timestamp_nanos(_value(progress, "timestamp"))
        batch_duration_ms = _float_value(_value(progress, "batchDuration"))
        batch_end_ns = None
        if batch_start_ns and batch_duration_ms is not None:
            batch_end_ns = batch_start_ns + int(batch_duration_ms * 1_000_000)

        span = tracer.start_span(
            f"streaming.batch.{query_name}",
            start_time=batch_start_ns,
        )
        try:
            for key, value in _progress_attributes(progress).items():
                span.set_attribute(key, value)
        finally:
            span.end(end_time=batch_end_ns)
    except Exception:
        logger.debug("Failed to emit streaming batch span", exc_info=True)


def _emit_error_span(tracer, query_name: str, event) -> None:
    if not _HAS_OTEL or tracer is None:
        return
    try:
        from opentelemetry.trace import StatusCode

        clean_name = clean_query_name(str(query_name))
        with tracer.start_as_current_span(f"streaming.query.terminated.{clean_name}") as span:
            exception = str(_value(event, "exception", ""))
            span.set_status(StatusCode.ERROR, exception)
            for key, value in _terminated_attributes(event).items():
                span.set_attribute(key, value)
    except Exception:
        logger.debug("Failed to emit streaming error span", exc_info=True)


def _progress_attributes(progress) -> dict[str, Any]:
    attrs = _base_attributes(_value(progress, "id"), _value(progress, "runId"), _value(progress, "name"))
    _set_attr(attrs, "spark.streaming.batch_id", _value(progress, "batchId"))
    _set_attr(attrs, "spark.streaming.batch_duration_ms", _value(progress, "batchDuration"))
    _set_attr(attrs, "spark.streaming.input_rows_per_second", _value(progress, "inputRowsPerSecond"))
    _set_attr(attrs, "spark.streaming.processed_rows_per_second", _value(progress, "processedRowsPerSecond"))
    _set_attr(attrs, "spark.streaming.num_input_rows", _value(progress, "numInputRows"))

    duration_ms = _value(progress, "durationMs")
    if isinstance(duration_ms, Mapping):
        for phase, duration in duration_ms.items():
            snake_phase = _camel_to_snake(str(phase))
            _set_attr(attrs, f"spark.streaming.duration.{snake_phase}_ms", duration)

    watermark = _mapping_get(_value(progress, "eventTime"), "watermark")
    _set_attr(attrs, "spark.streaming.watermark", watermark)

    state_ops = _sequence(_value(progress, "stateOperators"))
    if state_ops:
        _set_attr(attrs, "spark.streaming.state.operator_count", len(state_ops))
        _set_attr(
            attrs,
            "spark.streaming.state.total_memory_bytes",
            sum(_int_value(_value(op, "memoryUsedBytes")) or 0 for op in state_ops),
        )
        _set_attr(
            attrs,
            "spark.streaming.state.total_rows",
            sum(_int_value(_value(op, "numRowsTotal")) or 0 for op in state_ops),
        )

    sources = _sequence(_value(progress, "sources"))
    if sources:
        _set_attr(attrs, "spark.streaming.source_count", len(sources))
        for idx, source in enumerate(sources):
            prefix = f"spark.streaming.source.{idx}"
            _set_attr(attrs, f"{prefix}.description", _value(source, "description", ""))
            _set_attr(attrs, f"{prefix}.num_input_rows", _value(source, "numInputRows"))
            _set_attr(attrs, f"{prefix}.input_rows_per_second", _value(source, "inputRowsPerSecond"))

    sink = _value(progress, "sink")
    if sink is not None:
        _set_attr(attrs, "spark.streaming.sink.description", _value(sink, "description", ""))
        num_output_rows = _int_value(_value(sink, "numOutputRows"))
        if num_output_rows is not None and num_output_rows >= 0:
            _set_attr(attrs, "spark.streaming.sink.num_output_rows", num_output_rows)

    try:
        from pyspark_otel.readstream import readstream_attributes_for_progress
        attrs.update(readstream_attributes_for_progress(progress))
    except Exception:
        pass

    return sanitize_telemetry_attributes(attrs)


def _terminated_attributes(event) -> dict[str, Any]:
    attrs = _base_attributes(_value(event, "id"), _value(event, "runId"))
    _set_attr(attrs, "spark.streaming.exception", _value(event, "exception"))
    _set_attr(attrs, "spark.streaming.error_class", _value(event, "errorClassOnException"))
    return sanitize_telemetry_attributes(attrs)


def _base_attributes(query_id, run_id, query_name=None) -> dict[str, Any]:
    attrs = {
        "spark.streaming.query.id": str(query_id or ""),
        "spark.streaming.query.run_id": str(run_id or ""),
    }
    if query_name is not None:
        clean = clean_query_name(str(query_name))
        _set_attr(attrs, "spark.streaming.query.name", clean)
    return attrs


def _conf_bool(spark_session, key: str, *, default: bool) -> bool:
    try:
        value = spark_session.conf.get(key)
    except Exception:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in {"1", "true", "yes", "on", "y"}


def _value(obj, key: str, default=None):
    if obj is None:
        return default
    if isinstance(obj, Mapping):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _mapping_get(obj, key: str, default=None):
    if isinstance(obj, Mapping):
        return obj.get(key, default)
    return default


def _sequence(value) -> list[Any]:
    return list(value) if value is not None else []


def _set_attr(attrs: dict[str, Any], key: str, value) -> None:
    coerced = _coerce_attr(value)
    if coerced is not None:
        attrs[key] = coerced


def _coerce_attr(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, str):
        return value
    return _json_body(value)


def _int_value(value) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _float_value(value) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    return numeric if math.isfinite(numeric) else None


def _camel_to_snake(value: str) -> str:
    chars: list[str] = []
    for idx, char in enumerate(value):
        if idx > 0 and char.isupper() and value[idx - 1].islower():
            chars.append("_")
        chars.append(char.lower())
    return "".join(chars)


def _parsed_datetime(value) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _timestamp_nanos(value) -> int:
    parsed = _parsed_datetime(value)
    if parsed is None:
        return time.time_ns()
    return int(parsed.timestamp() * 1_000_000_000)


def _progress_json(progress) -> str:
    # StreamingQueryProgress.json is a property that returns the full JSON
    # including observedMetrics.  Read it via getattr to bypass _value's
    # Mapping.get() path which would miss it.
    raw_json = getattr(progress, "json", None)
    if callable(raw_json):
        try:
            raw_json = raw_json()
        except Exception:
            raw_json = None
    if isinstance(raw_json, str) and raw_json:
        return raw_json
    return _json_body(
        {
            "id": _str_or_none(_value(progress, "id")),
            "runId": _str_or_none(_value(progress, "runId")),
            "name": _value(progress, "name"),
            "timestamp": _value(progress, "timestamp"),
            "batchId": _value(progress, "batchId"),
            "batchDuration": _value(progress, "batchDuration"),
            "numInputRows": _value(progress, "numInputRows"),
            "inputRowsPerSecond": _value(progress, "inputRowsPerSecond"),
            "processedRowsPerSecond": _value(progress, "processedRowsPerSecond"),
        }
    )


def _json_body(payload) -> str:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=True, default=str)


def _event_body(event, *fields: str) -> str:
    return _json_body({
        field: _str_or_none(_value(event, field)) if field in {"id", "runId"} else _value(event, field)
        for field in fields
    })


def _str_or_none(value) -> str | None:
    if value is None:
        return None
    return str(value)


def _compute_offset_lag(latest_offset_json, end_offset_json) -> list[tuple[str, int, int]]:
    latest = _parse_offset_json(latest_offset_json)
    end = _parse_offset_json(end_offset_json)
    if latest is None or end is None:
        return []
    lags: list[tuple[str, int, int]] = []
    for topic, partitions in latest.items():
        end_partitions = end.get(topic, {})
        for partition, latest_offset in partitions.items():
            end_offset = end_partitions.get(partition)
            if end_offset is None:
                continue
            lags.append((topic, partition, latest_offset - end_offset))
    return lags


def _parse_offset_json(raw) -> dict[str, dict[int, int]] | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return None
    elif isinstance(raw, Mapping):
        parsed = raw
    else:
        return None
    if not isinstance(parsed, Mapping):
        return None
    result: dict[str, dict[int, int]] = {}
    for topic, partitions in parsed.items():
        if not isinstance(partitions, Mapping):
            continue
        topic_partitions: dict[int, int] = {}
        for partition, offset in partitions.items():
            try:
                topic_partitions[int(partition)] = int(offset)
            except (TypeError, ValueError):
                continue
        result[str(topic)] = topic_partitions
    return result
