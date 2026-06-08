"""Minimal Databricks custom model-serving telemetry sample.

Package this code with a custom MLflow pyfunc model. Configure the serving
endpoint with ``telemetry_config`` so the endpoint owns export to UC OTel
tables. This code creates custom spans, logs, and metrics and accepts upstream
trace context through the optional ``_otel_traceparent`` payload field.
"""

from __future__ import annotations

import logging
import os
from typing import Any

from pyspark_otel.model_serving import instrument_model_serving, traced_model_serving_predict

SERVICE_NAME = os.getenv("OTEL_SERVICE_NAME", "oteldemomodelserving")

logger = logging.getLogger("otel.demo.model_serving")
logger.setLevel(logging.INFO)
_otel = None
_prediction_counter = None


def _ensure_otel():
    global _otel, _prediction_counter
    if _otel is None:
        _otel = instrument_model_serving(
            service_name=SERVICE_NAME,
            model_name=os.getenv("DATABRICKS_MODEL_SERVING_MODEL_NAME", "demo.model"),
            model_version=os.getenv("DATABRICKS_MODEL_SERVING_MODEL_VERSION", ""),
            served_entity_name=os.getenv("DATABRICKS_MODEL_SERVING_SERVED_ENTITY_NAME", ""),
            workload_type=os.getenv("DATABRICKS_MODEL_SERVING_WORKLOAD_TYPE", ""),
            workload_size=os.getenv("DATABRICKS_MODEL_SERVING_WORKLOAD_SIZE", ""),
        )
        meter = _otel.meter("otel.demo.model_serving")
        _prediction_counter = meter.create_counter("demo.model_serving.predictions", unit="1")
    return _otel


def predict(model_input: Any) -> Any:
    """Minimal predict function for examples and pyfunc wrappers."""
    otel = _ensure_otel()
    try:
        row_count = len(model_input)
    except TypeError:
        row_count = 1

    with traced_model_serving_predict(
        otel,
        model_input,
        span_name="demo.model_serving.predict",
        tracer_name="otel.demo.model_serving",
        attributes={"model.input.rows": row_count},
    ) as (features, span):
        span.set_attribute("model.input.rows", row_count)
        otel.log(
            "model serving prediction received",
            attributes={"model.input.rows": row_count},
            event_name="model.predict",
        )
        if _prediction_counter is not None:
            _prediction_counter.add(row_count)
        logger.info("model serving prediction finished")
        return features


try:
    import mlflow.pyfunc
except ImportError:
    mlflow = None


if mlflow is not None:

    class DemoModel(mlflow.pyfunc.PythonModel):
        def predict(self, context, model_input):  # noqa: ANN001, D102
            return predict(model_input)
