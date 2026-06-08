"""Structured Streaming metric recording helpers."""

from __future__ import annotations

import logging
import threading
from collections.abc import Mapping
from typing import Any

from pyspark_otel._streaming_events import (
    _base_attributes,
    _compute_offset_lag,
    _float_value,
    _int_value,
    _mapping_get,
    _parsed_datetime,
    _sequence,
    _value,
    clean_query_name,
)

try:
    from opentelemetry.metrics import Observation
except ImportError:  # pragma: no cover - opentelemetry-api is a package dependency
    class Observation:
        def __init__(self, value, attributes):
            self.value = value
            self.attributes = attributes

logger = logging.getLogger("pyspark.otel.streaming")

_STREAMING_GAUGE_SPECS = (
    ("_input_rows_per_second_values", "spark.streaming.input_rows_per_second", "Input rows per second", "{rows}/s"),
    (
        "_processed_rows_per_second_values",
        "spark.streaming.processed_rows_per_second",
        "Processed rows per second",
        "{rows}/s",
    ),
    ("_state_memory_used_values", "spark.streaming.state.memory_used", "Total state operator memory used", "By"),
    ("_state_rows_total_values", "spark.streaming.state.rows_total", "Total rows in state store", "{rows}"),
    ("_watermark_delay_values", "spark.streaming.watermark_delay", "Delay between batch timestamp and watermark", "ms"),
    (
        "_source_input_rows_per_second_values",
        "spark.streaming.source.input_rows_per_second",
        "Input rows per second per source",
        "{rows}/s",
    ),
    (
        "_source_offset_lag_values",
        "spark.streaming.source.offset_lag",
        "Partition-level offset lag (latestOffset - endOffset)",
        "{offsets}",
    ),
    (
        "_observed_metric_values",
        "spark.streaming.observed_metric",
        "User-defined observed metrics from DataFrame.observe()",
        "",
    ),
)

_STREAMING_INSTRUMENT_SPECS = (
    ("_batch_duration", "create_histogram", "spark.streaming.batch_duration", "Streaming batch duration", "ms"),
    (
        "_state_rows_updated",
        "create_counter",
        "spark.streaming.state.rows_updated",
        "Rows updated in state store per batch",
        "{rows}",
    ),
    (
        "_state_rows_dropped_by_watermark",
        "create_counter",
        "spark.streaming.state.rows_dropped_by_watermark",
        "Rows dropped by watermark per batch",
        "{rows}",
    ),
    (
        "_source_input_rows",
        "create_counter",
        "spark.streaming.source.input_rows",
        "Total input rows per source",
        "{rows}",
    ),
    (
        "_sink_output_rows",
        "create_counter",
        "spark.streaming.sink.output_rows",
        "Total output rows written to sink",
        "{rows}",
    ),
)

_BATCH_DURATION_BUCKETS_MS = (
    5,
    10,
    25,
    50,
    100,
    250,
    500,
    1_000,
    2_500,
    5_000,
    10_000,
    30_000,
    60_000,
    120_000,
    300_000,
    600_000,
    1_200_000,
)


class _StreamingMetricsRecorder:
    _input_rows_per_second_values: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]]
    _processed_rows_per_second_values: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]]
    _state_memory_used_values: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]]
    _state_rows_total_values: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]]
    _watermark_delay_values: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]]
    _source_input_rows_per_second_values: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]]
    _source_offset_lag_values: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]]
    _observed_metric_values: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]]
    _batch_duration: Any
    _state_rows_updated: Any
    _state_rows_dropped_by_watermark: Any
    _source_input_rows: Any
    _sink_output_rows: Any

    def __init__(self, meter):
        self._gauge_lock = threading.Lock()
        for storage_attr, name, description, unit in _STREAMING_GAUGE_SPECS:
            setattr(self, storage_attr, {})
            kwargs = {"description": description, "callbacks": [self._observe_gauge(storage_attr, name)]}
            if unit:
                kwargs["unit"] = unit
            meter.create_observable_gauge(name, **kwargs)
        for attr, factory, name, description, unit in _STREAMING_INSTRUMENT_SPECS:
            kwargs = {"description": description, "unit": unit}
            if attr == "_batch_duration":
                kwargs["explicit_bucket_boundaries_advisory"] = _BATCH_DURATION_BUCKETS_MS
            try:
                instrument = getattr(meter, factory)(name, **kwargs)
            except TypeError:
                kwargs.pop("explicit_bucket_boundaries_advisory", None)
                instrument = getattr(meter, factory)(name, **kwargs)
            setattr(self, attr, instrument)

    def record(self, progress) -> None:
        attrs = _base_attributes(_value(progress, "id"), _value(progress, "runId"), _value(progress, "name"))
        self._set_gauge(
            self._input_rows_per_second_values,
            _float_value(_value(progress, "inputRowsPerSecond")),
            attrs,
        )
        self._set_gauge(
            self._processed_rows_per_second_values,
            _float_value(_value(progress, "processedRowsPerSecond")),
            attrs,
        )
        batch_duration = _float_value(_value(progress, "batchDuration"))
        if batch_duration is not None:
            self._batch_duration.record(batch_duration, attrs)

        state_ops = _sequence(_value(progress, "stateOperators"))
        if state_ops:
            total_memory = sum(_int_value(_value(op, "memoryUsedBytes")) or 0 for op in state_ops)
            total_rows = sum(_int_value(_value(op, "numRowsTotal")) or 0 for op in state_ops)
            updated_rows = sum(_int_value(_value(op, "numRowsUpdated")) or 0 for op in state_ops)
            dropped_rows = sum(_int_value(_value(op, "numRowsDroppedByWatermark")) or 0 for op in state_ops)
            self._set_gauge(self._state_memory_used_values, float(total_memory), attrs)
            self._set_gauge(self._state_rows_total_values, float(total_rows), attrs)
            if updated_rows > 0:
                self._state_rows_updated.add(updated_rows, attrs)
            if dropped_rows > 0:
                self._state_rows_dropped_by_watermark.add(dropped_rows, attrs)

        watermark = _mapping_get(_value(progress, "eventTime"), "watermark")
        batch_ts = _parsed_datetime(_value(progress, "timestamp"))
        watermark_ts = _parsed_datetime(watermark)
        if batch_ts is not None and watermark_ts is not None:
            delay_ms = (batch_ts - watermark_ts).total_seconds() * 1000.0
            if delay_ms >= 0:
                self._set_gauge(self._watermark_delay_values, delay_ms, attrs)

        self._record_sources(progress)

        sink = _value(progress, "sink")
        num_output_rows = _int_value(_value(sink, "numOutputRows"))
        if sink is not None and num_output_rows is not None and num_output_rows >= 0:
            sink_attrs = {
                "spark.streaming.query.id": str(_value(progress, "id", "")),
                "spark.streaming.sink.description": str(_value(sink, "description", "")),
            }
            self._sink_output_rows.add(num_output_rows, sink_attrs)

        self._record_observed_metrics(attrs, progress)

    def _record_sources(self, progress) -> None:
        for source in _sequence(_value(progress, "sources")):
            source_attrs = {
                "spark.streaming.query.id": str(_value(progress, "id", "")),
                "spark.streaming.source.description": str(_value(source, "description", "")),
            }
            self._set_gauge(
                self._source_input_rows_per_second_values,
                _float_value(_value(source, "inputRowsPerSecond")),
                source_attrs,
            )
            input_rows = _int_value(_value(source, "numInputRows"))
            if input_rows is not None and input_rows >= 0:
                self._source_input_rows.add(input_rows, source_attrs)
            for topic, partition, lag in _compute_offset_lag(
                _value(source, "latestOffset"),
                _value(source, "endOffset"),
            ):
                lag_attrs = {
                    "spark.streaming.query.id": str(_value(progress, "id", "")),
                    "spark.streaming.source.description": str(_value(source, "description", "")),
                    "messaging.destination.name": topic,
                    "messaging.kafka.destination.partition": partition,
                }
                self._set_gauge(self._source_offset_lag_values, float(lag), lag_attrs)

    def _record_observed_metrics(self, attrs: dict[str, Any], progress) -> None:
        observed = getattr(progress, "observedMetrics", None) or _value(progress, "observedMetrics")
        for obs_name, row in _observed_metric_items(observed):
            row_dict = _observed_metric_row_dict(row)
            if not row_dict:
                continue
            for metric_key, metric_val in row_dict.items():
                numeric = _float_value(metric_val)
                if numeric is None and isinstance(metric_val, (list, tuple)):
                    # Array values (e.g. percentile_approx returns [p01, p50, p90, p99])
                    # Emit each element as a separate gauge with an index attribute
                    for idx, elem in enumerate(metric_val):
                        elem_val = _float_value(elem)
                        if elem_val is not None:
                            obs_attrs = {
                                **attrs,
                                "spark.streaming.observed.name": obs_name,
                                "spark.streaming.observed.key": metric_key,
                                "spark.streaming.observed.index": idx,
                            }
                            self._set_gauge(self._observed_metric_values, elem_val, obs_attrs)
                elif numeric is not None:
                    obs_attrs = {
                        **attrs,
                        "spark.streaming.observed.name": obs_name,
                        "spark.streaming.observed.key": metric_key,
                    }
                    self._set_gauge(self._observed_metric_values, numeric, obs_attrs)

    def discard_query(
        self,
        *,
        query_id: str = "",
        run_id: str = "",
        query_name: str | None = None,
        query_name_match_safe: bool = False,
    ) -> None:
        """Drop cached gauge observations for a terminated streaming query."""
        query_id = str(query_id or "")
        run_id = str(run_id or "")
        cleaned_query_name = clean_query_name(str(query_name)) if query_name is not None else ""
        if not query_id and not run_id and not (cleaned_query_name and query_name_match_safe):
            return

        def _matches(attributes: dict[str, Any]) -> bool:
            return bool(
                (query_id and attributes.get("spark.streaming.query.id") == query_id)
                or (run_id and attributes.get("spark.streaming.query.run_id") == run_id)
            )

        def _matches_observed(attributes: dict[str, Any]) -> bool:
            if _matches(attributes):
                return True
            has_query_identity = bool(
                attributes.get("spark.streaming.query.id")
                or attributes.get("spark.streaming.query.run_id")
            )
            return bool(
                query_name_match_safe
                and cleaned_query_name
                and not has_query_identity
                and attributes.get("spark.streaming.query.name") == cleaned_query_name
            )

        self._discard_matching_gauge_values(_matches, _matches_observed)

    def _discard_matching_gauge_values(self, matches, matches_observed) -> None:
        with self._gauge_lock:
            for storage_name, *_ in _STREAMING_GAUGE_SPECS:
                if storage_name == "_observed_metric_values":
                    continue
                storage = getattr(self, storage_name)
                stale_keys = [key for key, (_, attributes) in storage.items() if matches(attributes)]
                for key in stale_keys:
                    storage.pop(key, None)
            stale_observed_keys = [
                key
                for key, (_, attributes) in self._observed_metric_values.items()
                if matches_observed(attributes)
            ]
            for key in stale_observed_keys:
                self._observed_metric_values.pop(key, None)

    def _set_gauge(
        self,
        storage: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]],
        value: float | None,
        attributes: dict[str, Any],
    ) -> None:
        if value is None:
            return
        key = tuple(sorted(attributes.items()))
        with self._gauge_lock:
            storage[key] = (value, dict(attributes))

    def _observe_gauge(self, storage_attr: str, metric_name: str):
        def _callback(_options):
            try:
                return self._observations(getattr(self, storage_attr))
            except Exception:
                logger.warning("Error in %s gauge callback", metric_name, exc_info=True)
                return []

        return _callback

    def _observations(
        self,
        storage: dict[tuple[tuple[str, Any], ...], tuple[float, dict[str, Any]]],
    ) -> list[Observation]:
        with self._gauge_lock:
            points = list(storage.values())
        return [Observation(value, attributes) for value, attributes in points]


def _observed_metric_items(observed: Any):
    if not observed:
        return ()
    if isinstance(observed, Mapping):
        return observed.items()
    if hasattr(observed, "asDict"):
        return _observed_metric_row_dict(observed).items()
    items = getattr(observed, "items", None)
    if callable(items):
        try:
            return list(items())
        except Exception:
            logger.debug("Could not read streaming observedMetrics items", exc_info=True)
            return ()
    try:
        return dict(observed).items()
    except Exception:
        logger.debug("Could not coerce streaming observedMetrics to a mapping", exc_info=True)
        return ()


def _observed_metric_row_dict(row: Any) -> dict[str, Any]:
    if hasattr(row, "asDict"):
        try:
            return dict(row.asDict())
        except Exception:
            logger.debug("Could not convert observedMetrics row with asDict()", exc_info=True)
            return {}
    if isinstance(row, Mapping):
        return dict(row)
    try:
        return dict(row)
    except Exception:
        logger.debug("Could not coerce observedMetrics row to a mapping", exc_info=True)
        return {}
