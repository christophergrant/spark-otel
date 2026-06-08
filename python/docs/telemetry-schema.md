# Telemetry Schema

`pyspark-otel` emits Databricks and Spark-specific attributes under a versioned schema:

```text
https://databricks.com/otel/pyspark-otel/schemas/0.1.0
```

The schema version is defined in `pyspark_otel.telemetry_schema`.

## Namespaces

| Prefix | Stability | Cardinality | Notes |
| --- | --- | --- | --- |
| `databricks.*` | stable | medium | Workspace, cluster, job, task, app, notebook, and pipeline identity. |
| `spark.*` | stable | medium | Spark operations, SQL actions, stages, tasks, and shared Spark metadata. |
| `spark.connect.*` | experimental | medium | Spark Connect request/response metadata and plan metrics. |
| `spark.streaming.*` | experimental | high | Structured Streaming progress, state, sources, and observed metrics. |
| `delta.*` | experimental | low | Delta Lake Python API operations. |
| `sdp.*` | experimental | medium | Databricks SDP pipeline updates, flows, expectations, and heartbeat events. |
| `db.query.*` | stable | high | Query attributes following OpenTelemetry database convention shape. |

## Databricks Surface

`databricks.surface` is a low-cardinality resource attribute that identifies
the Databricks execution surface that emitted telemetry. It is inferred from
runtime facts such as app/model-serving environment variables, SDP pipeline
identity, Spark Connect metadata, and Databricks compute type.

Known values:

| Value | Meaning |
| --- | --- |
| `apps` | Databricks Apps runtime. |
| `model_serving` | Databricks Model Serving runtime. |
| `sdp` | Databricks SDP / Lakeflow pipeline runtime. |
| `serverless` | Databricks serverless Spark runtime. |
| `classic` | Classic Databricks Spark compute, including job and interactive clusters. |
| `spark_connect` | Spark Connect client/runtime when no more specific Databricks surface is known. |

Capabilities such as GPUs are represented separately with attributes like
`databricks.gpu.name`; they are not separate surface values.

## Review Rules

- New namespaces require a schema version review.
- High-cardinality fields require explicit review and should have an opt-out or cap.
- SQL text, paths, headers, Spark options, and event payloads must pass through
  `telemetry_policy.sanitize_telemetry_attributes`.
- Sensitive values must be redacted before they reach span attributes, log bodies,
  metric attributes or diagnostics output.
- Attribute additions should update this document and add tests in
  `tests/test_telemetry_schema.py`.
