# Model Serving Producer

[`model.py`](model.py) is the minimal code to include in a custom Model Serving
model artifact.

The bundle lifecycle uses [`../bundle/03_model_serving.py`](../bundle/03_model_serving.py)
to register an equivalent pyfunc model, create or update a Serving endpoint,
query it, and write prediction telemetry to the shared OTLP tables. The
standalone `model.py` remains as the smallest copy/paste example for an
existing endpoint.

Create the serving endpoint with endpoint telemetry configured:

```json
{
  "telemetry_config": {
    "table_names": {
      "traces_table": "main.otel.otel_spans",
      "logs_table": "main.otel.otel_logs",
      "metrics_table": "main.otel.otel_metrics"
    }
  }
}
```

Set `OTEL_SERVICE_NAME=otel-demo-model-serving` on the served entity if you want
an explicit service name. The serving environment must include the
`pyspark-otel` wheel and the OTel HTTP exporter dependencies.

For trace propagation, include the optional `_otel_traceparent` field in
`dataframe_records` and in the MLflow model signature. If you carry richer
context, also include optional `_otel_tracestate` and `_otel_baggage` fields.
The sample strips these fields before inference.

The sample exports telemetry when `predict()` is called:

- span: `demo.model_serving.predict`
- log event: `model.predict`
- metric: `demo.model_serving.predictions`
