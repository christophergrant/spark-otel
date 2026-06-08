# pyspark-otel Python Guide

Complete guide to the `pyspark-otel` Python package.

Install the release wheel from your artifact store. If your package index
publishes `pyspark-otel`, `pip install pyspark-otel` is equivalent.

## Table of Contents

- [Structured Streaming](#structured-streaming)
- [Simple Workload Examples](#simple-workload-examples)
- [Setup Decision Tree](#setup-decision-tree)
- [Troubleshooting](#troubleshooting)
- [Generic OTel Interop](#generic-otel-interop)
- [Customization Hooks](#customization-hooks)
- [Logging](#logging)
- [Auto-Instrumentation](#auto-instrumentation)
- [Spark Connect (Serverless)](#spark-connect-serverless)
- [Table Setup](#table-setup)
- [Configuration](#configuration)
- [Configuration Reference](#configuration-reference)
- [UDF Tracing](#udf-tracing)
- [Databricks Resource Detection](#databricks-resource-detection)
- [SDP Pipeline Tracing](#sdp-pipeline-tracing)
- [Package Log Level](#package-log-level)

## Simple Workload Examples

For short copy-paste snippets by workload, use [../examples/simple_workloads/README.md](../examples/simple_workloads/README.md).

## Setup Decision Tree

Use [setup-decision-tree.md](setup-decision-tree.md) to pick the right path for
Serverless, Classic, Spark Connect, SDP, Model Serving, and open-source Spark.
The decision tree is GitHub-native Markdown with a Mermaid diagram and a table
fallback.

## Troubleshooting

Use [troubleshooting.md](troubleshooting.md) when setup succeeds but telemetry is
missing. It covers console sanity checks, `explain_config`, live validation, UC
tables, Serverless startup, Classic JVM ownership, and generic OTLP collector
issues.

## Generic OTel Interop

Use [otel-interop.md](otel-interop.md) for standard OTLP environment variables,
signal-specific endpoints, TLS/compression/timeout, resource attributes, and
fan-out routing. Backend-specific processors and transforms should normally live
in an OpenTelemetry Collector, Grafana Alloy, or vendor collector.

## Customization Hooks

Use [customization-hooks.md](customization-hooks.md) to drop spans, redact
attributes, or enrich generated spans through `configure_instrumentation_hooks`.

## Structured Streaming

For classic Spark and other runtimes that expose `StreamingQueryListener`, `instrument_streaming()` registers a Python listener that emits per-batch logs, metrics, and spans through the shared SDK configuration path:

```python
from pyspark_otel.streaming import instrument_streaming

instrument_streaming(spark, destination="analytics.otel")
```

This records query lifecycle events (`streaming.query.started`, `streaming.query.progress`, `streaming.query.idle`, `streaming.query.terminated`) plus batch-level attributes such as input rows, rows-per-second, watermark, state store usage, source details, and sink output rows.

By default, progress events also emit a batch span. Disable those with `emit_spans=False` if you only want logs and metrics:

```python
instrument_streaming(spark, destination="analytics.otel", emit_spans=False)
```

Remove the listener when you are done:

```python
from pyspark_otel.streaming import uninstrument_streaming

uninstrument_streaming(spark)
```

On Spark Connect and Databricks Serverless, there is no `StreamingQueryListener` API. Use `instrument()` there for Spark action tracing instead.

## Logging

Export Python log records to a Databricks UC table:

```python
from pyspark_otel.log_export import configure_log_export
import logging

configure_log_export(spark, destination="analytics.otel", create_tables=True)

logger = logging.getLogger("myapp")
logger.info("pipeline started")
logger.error("row validation failed")
```

On Databricks, the workspace endpoint is auto-detected and native auth is attempted first. The table is created with the official Databricks OTLP schema if it doesn't exist.

By default the table is named `otel_logs` (i.e. `analytics.otel.otel_logs`). Customize with `logs_table="my_logs"`.

### Failure forensics

For jobs where terminal errors matter more than batching efficiency, route
`ERROR` and higher logs through both synchronous OTLP and a durable Volume JSONL
sink:

```python
from pyspark_otel import instrument

instrument(
    spark,
    destination="analytics.otel",
    signals=("traces", "logs"),
    failure_log_dir="/Volumes/analytics/otel/failure_logs",
    failure_min_level="ERROR",
)
```

Logs below the threshold stay on the normal batched OTLP path. Logs at or above
the threshold are exported synchronously and written to the Volume. Process
failures use the same package-owned failure path when `failure_log_dir` is set.

### With OAuth or a custom endpoint

```python
from pyspark_otel.config import OtelAuthConfig, OtelConfig
from pyspark_otel.log_export import configure_log_export

cfg = OtelConfig.for_unity_catalog(
    catalog="analytics",
    schema="otel",
    logs_table="otel_logs",
    endpoint="https://<workspace>.cloud.databricks.com/api/2.0/otel",
    auth=OtelAuthConfig(
        mode="oauth",
        client_id="<client-id>",
        client_secret="<client-secret>",
        scopes="all-apis",
    ),
)

configure_log_export(spark, config=cfg)
```

### Stopping log export

```python
from pyspark_otel.log_export import unconfigure_log_export
unconfigure_log_export()
```

---

## Auto-Instrumentation

Automatically trace every Spark action your Python code triggers:

```python
from pyspark_otel import instrument

instrument(spark)
```

Every `spark.sql()`, `.collect()`, `.save()`, and 30+ other DataFrame/Writer methods now propagate trace context. Spark operations appear as children of your existing spans with zero additional code.

For Databricks UC-backed export, prefer the destination shorthand:

```python
instrument(spark, destination="analytics.otel")
```

That resolves `analytics.otel.otel_spans`, `analytics.otel.otel_logs`, and `analytics.otel.otel_metrics`. To enable a subset:

```python
instrument(spark, destination="analytics.otel", signals=("traces", "metrics"))
```

If Delta Lake's Python API is installed, `instrument()` also patches `delta.tables` execution methods so Delta table mutations, merges, table builder execution, and optimize execution appear as `delta.*` spans.

### Correlating logs with traces

When you combine log export with tracing, log records emitted inside an active span automatically get the span's `trace_id` and `span_id`. This lets you jump from a log line to the exact trace in your backend:

```python
from pyspark_otel.context import traced_spark
from pyspark_otel.log_export import configure_log_export
import logging

configure_log_export(spark, destination="my_catalog.otel", create_tables=True)
logger = logging.getLogger("my.app")

with traced_spark(spark, "etl.load"):
    logger.info("starting load")       # ← has trace_id + span_id
    spark.sql("SELECT * FROM t").collect()

logger.info("finished")               # ← exported, but no trace context
```

Logs emitted outside a span are still exported, just without trace correlation.


By default `instrument()` creates Python-side spans on Spark Connect and Databricks Serverless. On Classic clusters where a `pyspark-otel` JVM listener or plugin is already configured, it defaults to propagation-only to avoid duplicate Spark telemetry. You can still force either mode:

```python
instrument(spark, create_spans=True)
instrument(spark, create_spans=False)
```

`instrument()` does not send a live OTLP validation probe unless requested:

```python
instrument(spark, destination="analytics.otel", validation="warn")   # best effort
instrument(spark, destination="analytics.otel", validation="raise")  # fail setup on validation failure
```

For stdout debugging, use console exporters:

```python
instrument(spark, console=True)
spark.sql("SELECT 1").collect()
```

`console=True` keeps the same Spark patching behavior and writes stdout JSONL
records. With no destination or endpoint it skips Databricks UC table routing,
OTLP endpoint setup, and validation probes. With `destination=` or `endpoint=`,
console output runs alongside normal UC/OTLP export. By default it enables
console traces, logs, and metrics; pass `signals=("traces",)` if you only want
span output.

Driver-side Spark action spans can be bounded without disabling export:

```python
instrument(spark, destination="analytics.otel", sample_rate=0.1, max_spans_per_session=1000)
instrument(spark, destination="analytics.otel", max_attribute_bytes=2048)
```

Preview the resolved setup without patching Spark, creating tables, or probing OTLP:

```python
from pyspark_otel import explain_config

plan = explain_config(
    spark,
    destination="analytics.otel",
    signals="traces,logs",
    failure_log_dir="/Volumes/analytics/otel/failure_logs",
)
print(plan.as_dict())
print(plan.config_resolution["sources"])
print(plan.failure_log_routing.as_dict())
```

Privacy controls are available without building an `OtelConfig`:

```python
instrument(spark, privacy="safe")
instrument(spark, capture_sql_text=False, capture_paths=False)
```

### Manual spans

For fine-grained control, wrap specific sections:

```python
from pyspark_otel.context import traced_spark

with traced_spark(spark, "etl.transform_customers"):
    df = spark.sql("SELECT * FROM customers WHERE active = true")
    df.write.mode("overwrite").saveAsTable("active_customers")
```

Everything inside the block — SQL queries, jobs, stages, tasks — appears as a child of the `etl.transform_customers` span.

### What gets instrumented

**DataFrame actions:** `collect`, `count`, `first`, `head`, `take`, `tail`, `toPandas`, `toArrow`, `toLocalIterator`, `show`, `foreach`, `foreachPartition`, `isEmpty`, `approxQuantile`, `corr`, `cov`

**DataFrameWriter:** `save`, `saveAsTable`, `insertInto`, `csv`, `json`, `parquet`, `orc`, `text`, `xml`, `excel`, `jdbc`

**DataFrameWriterV2:** `create`, `replace`, `createOrReplace`, `append`, `overwrite`, `overwritePartitions`

**Delta Lake:** `DeltaTable.delete`, `update`, `vacuum`, `history`, `detail`, restore/upgrade methods, `DeltaMergeBuilder.execute`, `DeltaTableBuilder.execute`, `DeltaOptimizeBuilder.executeCompaction`, `DeltaOptimizeBuilder.executeZOrderBy`

**SparkSession:** `sql`

### Stopping instrumentation

```python
from pyspark_otel.auto import uninstrument
uninstrument(spark)
```

The handle returned by `instrument()` owns the same cleanup:

```python
handle = instrument(spark, destination="analytics.otel")
handle.close()
```

---

## Spark Connect (Serverless)

On Databricks Serverless, there's no JVM to run a listener. `instrument()` auto-detects Connect sessions and installs a gRPC interceptor that captures operation IDs, execution metrics, and timing directly from the Connect protocol.

### Enforcing instrumentation at environment startup

Databricks Serverless installs notebook and job dependencies into a Python
virtual environment and restarts Python when those dependencies change. Because
Serverless does not support init scripts, the practical way to auto-run
`instrument()` is a dedicated startup dependency.

Use the companion wheel in
[`packages/databricks_serverless_startup/`](../packages/databricks_serverless_startup/):

```text
databricks-serverless-otel-startup
```

That wheel installs a top-level `.pth` file:

```text
databricks_serverless_otel_startup.pth
```

which imports a bootstrap module that calls:

```python
from pyspark_otel.startup import install

install()
```

`install()` is the higher-level Databricks startup path. It:

- instruments an already-visible `spark` session if one exists
- patches loaded builder entry points
- registers Databricks private post-import hooks
- registers `SparkContext._add_after_init_hook(...)` when available

This companion wheel should be installed only in Databricks Serverless
environments. The main `pyspark-otel` wheel remains the general-purpose package
for classic, Connect, and Serverless.

Example base environment:

```yaml
environment_version: "4"
dependencies:
  - /Workspace/Shared/wheels/pyspark_otel-<version>-py3-none-any.whl
  - /Workspace/Shared/wheels/databricks_serverless_otel_startup-<version>-py3-none-any.whl
```

The companion wheel only guarantees startup instrumentation. Export routing
still comes from the usual config sources:

- `spark.otel.*`
- `PYSPARK_OTEL_DATABRICKS_DESTINATION`
- `PYSPARK_OTEL_*`
- explicit `OtelConfig`

Emergency kill switch:

- Set `PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED=1` to skip startup hook
  installation entirely.

Smoke notebook:

- Use [`examples/serverless_autostart/serverless_startup_smoke.py`](../examples/serverless_autostart/serverless_startup_smoke.py)
  to confirm whether the startup wheel loaded and whether the kill switch is
  active in a live Serverless session.

---

## Table Setup

Create all three OTLP UC tables (logs, spans, metrics) in one call:

```python
from pyspark_otel.tables import ensure_otel_tables

tables = ensure_otel_tables(spark, catalog="my_catalog", schema="otel")
# {'logs': 'my_catalog.otel.otel_logs',
#  'traces': 'my_catalog.otel.otel_spans',
#  'metrics': 'my_catalog.otel.otel_metrics'}
```

Tables are created with the official Databricks OTLP v2 schema (`USING DELTA`, `otel.schemaVersion = v2`). Custom table names are supported:

```python
ensure_otel_tables(
    spark, "my_catalog", "otel",
    logs_table="my_logs",
    traces_table="my_traces",
    metrics_table="my_metrics",
)
```

---

## Configuration

### Databricks Unity Catalog tables

Route all signals (traces, logs, metrics) to UC tables:

```python
from pyspark_otel.config import OtelAuthConfig, OtelConfig

cfg = OtelConfig.for_unity_catalog(
    catalog="analytics",
    schema="otel",
    traces_table="otel_spans",
    logs_table="otel_logs",
    metrics_table="otel_metrics",
    endpoint="https://<workspace>.cloud.databricks.com/api/2.0/otel",
    auth=OtelAuthConfig(mode="native"),
)
```

For non-Spark Python code outside Databricks, use a Databricks CLI/SDK profile
with the standalone exporters:

```python
from opentelemetry import trace
from pyspark_otel.trace_export import configure_trace_export

configure_trace_export(
    destination="analytics.otel",
    profile="DEFAULT",
    service_name="my-app",
)

tracer = trace.get_tracer("my-app")
```

This writes spans to `analytics.otel.otel_spans`. For a full table path, pass
the signal-specific table argument:

```python
configure_trace_export(
    traces_table="analytics.otel.custom_spans",
    profile="DEFAULT",
    service_name="my-app",
)
```

For all signals, `destination` must be a schema. Use explicit `traces_table=`,
`logs_table=`, and `metrics_table=` for full custom table paths.

### Generic OTLP endpoint

```python
cfg = OtelConfig.for_otel_endpoint(
    endpoint="https://otel-collector.internal:4318",
    service_name="my-spark-job",
)
```

### Authentication

```python
from pyspark_otel.config import OtelAuthConfig

OtelAuthConfig(mode="native")     # Databricks native auth (auto-detects from environment)
OtelAuthConfig(mode="oauth", client_id="...", client_secret="...", scopes="all-apis")
OtelAuthConfig(mode="bearer", token="dapi...")
OtelAuthConfig(mode="basic", basic_username="user", basic_password="pass")
```

---

## Configuration Reference

Everything can be configured three ways (highest precedence first):

1. **Python API** — `OtelConfig`, `OtelAuthConfig`, or function parameters
2. **Spark conf** — `spark.conf.set("spark.otel.*", value)` or cluster config
3. **Environment variables** — `export PYSPARK_OTEL_*=value`

`destination` is a schema shorthand. Signal-specific table parameters and
Spark conf/env table settings override the default tables derived from it.

Prefer the Python API for notebooks and jobs you own. Prefer Spark conf for
cluster or Serverless base-environment rollout. Environment variables are mainly
for package-index, CI, and container deployment paths.

### Endpoint & Protocol

| Spark Config | Env Variable | Default | Description |
|---|---|---|---|
| `spark.otel.exporter.otlp.endpoint` | `PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_ENDPOINT` | | OTLP endpoint URL |
| `spark.otel.exporter.otlp.protocol` | `PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL` / `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf` | `http/protobuf` or `grpc` |
| `spark.otel.exporter.otlp.headers` | `PYSPARK_OTEL_EXPORTER_OTLP_HEADERS` / `OTEL_EXPORTER_OTLP_HEADERS` | | Comma-separated `key=value` pairs |
| `spark.otel.exporter.otlp.timeout` | | `10000` | Export timeout (ms) |
| `spark.otel.service.name` | `PYSPARK_OTEL_SERVICE_NAME` | `spark` | OTel service name |

`instrument(..., console=True)` is API-only. With no explicit destination or
endpoint, it writes enabled Python signals to stdout only. With normal routing
configured, it writes stdout JSONL and keeps the configured OTLP export path.

### Databricks UC Tables

| Spark Config | Env Variable | Description |
|---|---|---|
| `spark.otel.databricks.destination` | `PYSPARK_OTEL_DATABRICKS_DESTINATION` | UC destination shorthand, e.g. `catalog.schema` |
| `spark.otel.databricks.traces.table` | `PYSPARK_OTEL_DATABRICKS_TRACES_TABLE` | FQ table for traces (e.g. `catalog.schema.spans`) |
| `spark.otel.databricks.logs.table` | `PYSPARK_OTEL_DATABRICKS_LOGS_TABLE` | FQ table for logs |
| `spark.otel.databricks.metrics.table` | `PYSPARK_OTEL_DATABRICKS_METRICS_TABLE` | FQ table for metrics |

### Authentication

| Spark Config | Env Variable | Default | Description |
|---|---|---|---|
| `spark.otel.auth.mode` | `PYSPARK_OTEL_AUTH_MODE` | `auto` | `auto`, `oauth`, `bearer`, `basic`, `native`, `custom`, `none` |
| `spark.otel.auth.client.id` | `PYSPARK_OTEL_AUTH_CLIENT_ID` | | OAuth client ID |
| `spark.otel.auth.client.secret` | `PYSPARK_OTEL_AUTH_CLIENT_SECRET` | | OAuth client secret |
| `spark.otel.auth.token` | `PYSPARK_OTEL_AUTH_TOKEN` | | Static bearer token |
| `spark.otel.auth.token.url` | `PYSPARK_OTEL_AUTH_TOKEN_URL` | | OAuth token endpoint |
| `spark.otel.auth.scopes` | `PYSPARK_OTEL_AUTH_SCOPES` | `all-apis` | OAuth scopes |
| `spark.otel.auth.basic.username` | `PYSPARK_OTEL_AUTH_BASIC_USERNAME` | | HTTP Basic username |
| `spark.otel.auth.basic.password` | `PYSPARK_OTEL_AUTH_BASIC_PASSWORD` | | HTTP Basic password |
| `spark.otel.auth.headers` | `PYSPARK_OTEL_AUTH_HEADERS` | | Custom auth headers (comma-separated `key=value`) |

### Failure Forensics

| Spark Config | Env Variable | Default | Description |
|---|---|---|---|
| `spark.otel.logs.failure.path` | `PYSPARK_OTEL_FAILURE_LOG_DIR` | | Volume/local directory for durable failure JSONL records |
| `spark.otel.logs.failure.min_level` | `PYSPARK_OTEL_FAILURE_MIN_LEVEL` | `ERROR` | Threshold routed through synchronous OTLP plus Volume |

### Batch Span Processor

| Spark Config | Default | Description |
|---|---|---|
| `spark.otel.bsp.schedule.delay` | `5000` | Batch export interval (ms) |
| `spark.otel.bsp.export.timeout` | `30000` | Batch export timeout (ms) |
| `spark.otel.bsp.max.queue.size` | `2048` | Max queued spans before dropping |

### UDF Tracing

| Spark Config | Env Variable | Default | Description |
|---|---|---|---|
| `spark.otel.udf.trace.enabled` | `PYSPARK_OTEL_UDF_TRACE_ENABLED` | `true` | Enable/disable UDF span creation |
| `spark.otel.udf.trace.sample.rate` | `PYSPARK_OTEL_UDF_TRACE_SAMPLE_RATE` | scalar `0.01`, batch `1.0` | Sampling rate `[0.0, 1.0]` |
| `spark.otel.udf.trace.max.spans.per.task` | `PYSPARK_OTEL_UDF_TRACE_MAX_SPANS_PER_TASK` | `1000` | Max spans per task |
| `spark.otel.udf.trace.root.on.missing_parent` | `PYSPARK_OTEL_UDF_TRACE_ROOT_ON_MISSING_PARENT` | `false` | Create root spans when no parent context |
| `spark.otel.udf.trace.record.batch.size` | `PYSPARK_OTEL_UDF_TRACE_RECORD_BATCH_SIZE` | `true` | Record batch sizes as span attributes |

### Package Logging

| Spark Config | Env Variable | Default | Description |
|---|---|---|---|
| `spark.otel.python.log.level` | `PYSPARK_OTEL_LOG_LEVEL` | `WARNING` | pyspark-otel's own log level |

---

## UDF Tracing

Trace context propagates into UDFs running on executors, giving you visibility from driver code through to each executor task.

### Create child spans inside UDFs

```python
from pyspark_otel.udf import traced_udf, traced_pandas_udf

@traced_udf("string", span_name="udf.enrich")
def enrich(value):
    return value.upper()

@traced_pandas_udf("double", span_name="udf.score")
def score_batch(values):
    return values * 2.0
```

### Batch UDFs

```python
from pyspark_otel.udf import traced_apply_in_arrow, traced_map_in_pandas

def transform_impl(iterator):
    for batch in iterator:
        yield batch * 2

transform = traced_map_in_pandas(transform_impl, span_name="udf.transform")
out = df.mapInPandas(transform, schema=df.schema)
```

### Propagate context to outbound HTTP calls

```python
from pyspark.sql.functions import udf
from pyspark_otel.udf import trace_headers

@udf("string")
def call_api(row_id):
    import requests
    headers = trace_headers()  # {"traceparent": "00-...", "tracestate": "..."}
    return requests.get(f"https://api/v1/{row_id}", headers=headers).text
```

### UDF span controls

All UDF tracing can be tuned via Spark config or environment variables:

| Setting | Spark Config | Env Variable | Default |
|---|---|---|---|
| Enable/disable | `spark.otel.udf.trace.enabled` | `PYSPARK_OTEL_UDF_TRACE_ENABLED` | `true` |
| Sample rate | `spark.otel.udf.trace.sample.rate` | `PYSPARK_OTEL_UDF_TRACE_SAMPLE_RATE` | scalar `0.01`, batch `1.0` |
| Max spans per task | `spark.otel.udf.trace.max.spans.per.task` | `PYSPARK_OTEL_UDF_TRACE_MAX_SPANS_PER_TASK` | `1000` |
| Root spans without parent | `spark.otel.udf.trace.root.on.missing_parent` | `PYSPARK_OTEL_UDF_TRACE_ROOT_ON_MISSING_PARENT` | `false` |
| Record batch sizes | `spark.otel.udf.trace.record.batch.size` | `PYSPARK_OTEL_UDF_TRACE_RECORD_BATCH_SIZE` | `true` |

---

## Databricks Resource Detection

Auto-discover Databricks environment attributes (workspace, cluster, job, notebook):

```python
from pyspark_otel.resource import DatabricksResourceDetector

detector = DatabricksResourceDetector(spark)
resource = detector.detect()
# Resource({"databricks.workspace.id": "123", "databricks.cluster.id": "abc", ...})
```

Detected attributes include:
- `databricks.workspace.id`, `databricks.workspace.url`
- `databricks.cluster.id`, `databricks.cluster.name`
- `databricks.runtime.version`
- `cloud.provider`, `cloud.region`
- `databricks.job.id`, `databricks.job.run.id`, `databricks.job.run.task.id`, `databricks.job.task.key`
- `databricks.notebook.id`, `databricks.notebook.name`
- `databricks.is.spark.connect`, `databricks.is.serverless`

### Sending resource context to executors

OTel `Resource` objects can't be pickled. Use `SerializableResource` to ship them to UDFs:

```python
from pyspark_otel.resource import DatabricksResourceDetector, SerializableResource

sr = SerializableResource.from_resource(DatabricksResourceDetector(spark).detect())
sr_json = sr.to_json()  # or sr.to_pickle()

# On executor:
resource = SerializableResource.from_json(sr_json).to_resource()
```

---

## SDP Pipeline Tracing

For Databricks Serverless Data Pipelines. Hooks into the pipeline's event log via `@sdp.on_event_hook` and converts each pipeline update into OTel spans. Only works inside a running pipeline notebook.

```python
from pyspark_otel.sdp import instrument_sdp

instrument_sdp(
    endpoint="https://<workspace>.cloud.databricks.com/api/2.0/otel",
    traces_table="catalog.schema.otel_spans",
    service_name="my-pipeline",
)
```

Events are buffered by `update_id`. When an update reaches a terminal state (COMPLETED/FAILED/CANCELED), the full trace hierarchy is reconstructed and exported:

```
sdp.pipeline.update {update_id}                  ← root span
  +-- sdp.flow.raw_events                        ← child span per flow
  │     output_rows=50000, dq.dropped=3
  │     event: sdp.flow.progress                  ← progress checkpoints
  │     event: sdp.data_quality.expectation       ← DQ results
  +-- sdp.flow.enriched_customers
        output_rows=48500
```

Each flow span includes attributes for output rows, backlog, data quality stats, source code location, and progress checkpoint events with metrics.

Stop with:

```python
from pyspark_otel.sdp import stop_sdp
stop_sdp()
```

## Package Log Level

Control pyspark-otel's own log verbosity (not your application logs):

```python
from pyspark_otel.logging_config import configure_logging
configure_logging("DEBUG")  # DEBUG, INFO, WARNING (default), ERROR
```

Or: `export PYSPARK_OTEL_LOG_LEVEL=DEBUG`
