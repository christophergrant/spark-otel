"""Payload-based context propagation helpers for Databricks model serving."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import contextmanager
from typing import Any, cast

MODEL_SERVING_TRACEPARENT_FIELD = "_otel_traceparent"
MODEL_SERVING_TRACESTATE_FIELD = "_otel_tracestate"
MODEL_SERVING_BAGGAGE_FIELD = "_otel_baggage"


def inject_model_serving_trace_context(
    records: Mapping[str, Any] | list[Mapping[str, Any]],
    *,
    traceparent_field: str = MODEL_SERVING_TRACEPARENT_FIELD,
    tracestate_field: str = MODEL_SERVING_TRACESTATE_FIELD,
    baggage_field: str = MODEL_SERVING_BAGGAGE_FIELD,
    context=None,
) -> dict[str, Any] | list[dict[str, Any]]:
    """Return Model Serving request records with OTel context fields attached."""
    from opentelemetry.propagate import inject

    carrier: dict[str, str] = {}
    inject(carrier, context=context)
    fields = _carrier_to_model_serving_fields(
        carrier,
        traceparent_field=traceparent_field,
        tracestate_field=tracestate_field,
        baggage_field=baggage_field,
    )
    if isinstance(records, Mapping):
        typed_record = cast(Mapping[str, Any], records)
        return {**dict(typed_record), **fields}
    if isinstance(records, list):
        typed_records = cast(list[Mapping[str, Any]], records)
        return [{**dict(record), **fields} for record in typed_records]
    raise TypeError("records must be a mapping or list of mappings")


def extract_model_serving_trace_context(
    model_input: Any,
    *,
    traceparent_field: str = MODEL_SERVING_TRACEPARENT_FIELD,
    tracestate_field: str = MODEL_SERVING_TRACESTATE_FIELD,
    baggage_field: str = MODEL_SERVING_BAGGAGE_FIELD,
):
    """Extract an OpenTelemetry context from Model Serving payload fields."""
    from opentelemetry.propagate import extract

    carrier = _model_serving_fields_to_carrier(
        model_input,
        traceparent_field=traceparent_field,
        tracestate_field=tracestate_field,
        baggage_field=baggage_field,
    )
    if not carrier:
        return None
    return extract(carrier)


def strip_model_serving_trace_context(
    model_input: Any,
    *,
    traceparent_field: str = MODEL_SERVING_TRACEPARENT_FIELD,
    tracestate_field: str = MODEL_SERVING_TRACESTATE_FIELD,
    baggage_field: str = MODEL_SERVING_BAGGAGE_FIELD,
) -> Any:
    """Remove synthetic OTel payload fields before running model inference."""
    fields = [traceparent_field, tracestate_field, baggage_field]
    present_fields = _present_model_serving_fields(model_input, fields)
    if not present_fields:
        return model_input

    if hasattr(model_input, "columns") and hasattr(model_input, "drop"):
        return model_input.drop(columns=present_fields, errors="ignore")
    if isinstance(model_input, Mapping):
        return {key: value for key, value in model_input.items() if key not in present_fields}
    if isinstance(model_input, list):
        return [
            {key: value for key, value in record.items() if key not in present_fields}
            if isinstance(record, Mapping)
            else record
            for record in model_input
        ]
    return model_input


@contextmanager
def traced_model_serving_predict(
    handle: Any,
    model_input: Any,
    *,
    span_name: str = "model_serving.predict",
    tracer_name: str = "pyspark_otel.model_serving",
    tracer_version: str | None = None,
    traceparent_field: str = MODEL_SERVING_TRACEPARENT_FIELD,
    tracestate_field: str = MODEL_SERVING_TRACESTATE_FIELD,
    baggage_field: str = MODEL_SERVING_BAGGAGE_FIELD,
    attributes: Mapping[str, Any] | None = None,
    strip_context_fields: bool = True,
):
    """Start a ``SERVER`` span for ``predict()`` using payload context."""
    from opentelemetry.trace import SpanKind

    parent_context = extract_model_serving_trace_context(
        model_input,
        traceparent_field=traceparent_field,
        tracestate_field=tracestate_field,
        baggage_field=baggage_field,
    )
    feature_input = (
        strip_model_serving_trace_context(
            model_input,
            traceparent_field=traceparent_field,
            tracestate_field=tracestate_field,
            baggage_field=baggage_field,
        )
        if strip_context_fields
        else model_input
    )

    span_kwargs: dict[str, Any] = {"kind": SpanKind.SERVER}
    if parent_context is not None:
        span_kwargs["context"] = parent_context

    tracer = handle.tracer(tracer_name, tracer_version)
    with tracer.start_as_current_span(span_name, **span_kwargs) as span:
        try:
            for key, value in (attributes or {}).items():
                if value is not None:
                    span.set_attribute(key, value)
            yield feature_input, span
        except Exception as exc:
            from pyspark_otel._udf_attributes import _record_span_error

            _record_span_error(span, exc)
            raise


def model_serving_endpoint_telemetry_config(
    destination: str,
    *,
    traces_table: str = "otel_spans",
    logs_table: str = "otel_logs",
    metrics_table: str = "otel_metrics",
) -> dict[str, Any]:
    """Return the Serving endpoint telemetry config for UC OTel tables."""
    parts = [part.strip() for part in str(destination or "").split(".")]
    if len(parts) != 2 or not all(parts):
        raise ValueError("destination must be catalog.schema")
    catalog, schema = parts
    return {
        "telemetry_config": {
            "table_names": {
                "traces_table": f"{catalog}.{schema}.{traces_table}",
                "logs_table": f"{catalog}.{schema}.{logs_table}",
                "metrics_table": f"{catalog}.{schema}.{metrics_table}",
            }
        }
    }


def _carrier_to_model_serving_fields(
    carrier: Mapping[str, str],
    *,
    traceparent_field: str,
    tracestate_field: str,
    baggage_field: str,
) -> dict[str, str]:
    fields: dict[str, str] = {}
    for carrier_key, field_name in (
        ("traceparent", traceparent_field),
        ("tracestate", tracestate_field),
        ("baggage", baggage_field),
    ):
        if not field_name:
            continue
        value = _clean_context_value(carrier.get(carrier_key))
        if value:
            fields[field_name] = value
    return fields


def _model_serving_fields_to_carrier(
    model_input: Any,
    *,
    traceparent_field: str,
    tracestate_field: str,
    baggage_field: str,
) -> dict[str, str]:
    carrier: dict[str, str] = {}
    for carrier_key, field_name in (
        ("traceparent", traceparent_field),
        ("tracestate", tracestate_field),
        ("baggage", baggage_field),
    ):
        if not field_name:
            continue
        value = _model_serving_field_value(model_input, field_name)
        if value:
            carrier[carrier_key] = value
    return carrier


def _present_model_serving_fields(model_input: Any, fields: list[str]) -> list[str]:
    clean_fields = [field for field in fields if field]
    if hasattr(model_input, "columns"):
        columns = set(getattr(model_input, "columns", ()))
        return [field for field in clean_fields if field in columns]
    if isinstance(model_input, Mapping):
        return [field for field in clean_fields if field in model_input]
    if isinstance(model_input, list):
        present = {
            field
            for record in model_input
            if isinstance(record, Mapping)
            for field in clean_fields
            if field in record
        }
        return [field for field in clean_fields if field in present]
    return []


def _model_serving_field_value(model_input: Any, field: str) -> str | None:
    value = None
    if hasattr(model_input, "columns") and field in getattr(model_input, "columns", ()):
        try:
            if len(model_input) == 0:
                return None
        except TypeError:
            pass
        column = model_input[field]
        try:
            value = column.iloc[0]
        except AttributeError:
            value = column[0]
    elif isinstance(model_input, Mapping):
        value = model_input.get(field)
    elif isinstance(model_input, list) and model_input:
        first = model_input[0]
        if isinstance(first, Mapping):
            value = first.get(field)
    return _clean_context_value(value)


def _clean_context_value(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"none", "nan", "<na>", "null"}:
        return None
    return text
