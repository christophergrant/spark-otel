# pyspark-otel API Reference

## Quick Start

```python
from pyspark_otel import instrument
instrument(spark)
```

That's it for most cases. For fine-grained control, see the modules below.

---

## `pyspark_otel` (top-level)

The package root lazy-exports the common runtime APIs while keeping optional imports lazy.
Direct module imports are still supported.

```python
from pyspark_otel import instrument, traced_spark
```

The package root exports the recommended runtime APIs: `instrument`,
`explain_config`, `validate_config`, streaming/SDP/Model Serving entrypoints,
UDF helpers, and `traced_spark`. Cleanup helpers, advanced config classes, and
standalone exporters remain available from their modules.

---

## `pyspark_otel.context` — Manual Trace Propagation

### `inject_trace_context(spark_session) -> Optional[str]`

Inject the current OTel span's W3C `traceparent` into Spark via `addTag()`. Call before triggering Spark actions so the JVM-side OtelSparkListener can parent its spans to yours.

Returns the traceparent value, or `None` if no active span.

### `clear_trace_context(spark_session, traceparent=None) -> None`

Remove trace context tags from Spark. If `traceparent` is provided, removes that specific tag. Otherwise removes any tag starting with `traceparent:`.

### `traced_spark(spark_session, name, **span_kwargs)` *(context manager)*

Create an OTel span and propagate its context to Spark for the duration of the block.

```python
with traced_spark(spark, "etl.load_customers") as span:
    df = spark.sql("SELECT * FROM customers")
    df.collect()
```

All Spark jobs triggered inside the block become children of this span.

---

## `pyspark_otel.auto` — Automatic Instrumentation

### `instrument(spark_session, *, destination=None, endpoint=None, service_name=None, create_spans=None, create_tables=True, validation="off", console=False, export_interval_millis=None, config=None, signals=None, privacy=None, capture_sql_text=None, capture_paths=None, capture_plan_fingerprint=None, capture_plan_literal_fingerprint=None, sample_rate=None, max_spans_per_session=None, max_attribute_bytes=None, failure_log_dir=None, failure_min_level=None, ...) -> OtelHandle`

Patch `SparkSession.sql` and `DataFrame`/`DataFrameWriter`/`DataFrameWriterV2` action methods to create spans and propagate trace context to the JVM. On Spark Connect sessions, also installs a gRPC interceptor.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `spark_session` | `SparkSession` | *required* | The active SparkSession |
| `destination` | `str` | `None` | UC destination shorthand, e.g. `catalog.schema`; resolves default signal tables |
| `endpoint` | `str` | `None` | Explicit OTLP endpoint |
| `service_name` | `str` | `None` | OTel service name override |
| `signals` | `Sequence[str] \| str` | `None` | Signal subset: `traces`, `metrics`, `logs`, or comma-separated string |
| `create_spans` | `bool \| None` | `None` | Auto: create spans on Connect/Serverless; use propagation-only on Classic when a JVM OTel listener/plugin is detected |
| `create_tables` | `bool` | `True` | Auto-create UC tables when `destination` is provided |
| `validation` | `str` | `"off"` | `"off"`, `"warn"`, or `"raise"` for live OTLP setup probes |
| `console` | `bool` | `False` | Add stdout JSONL console exporters; console-only when no destination/endpoint is configured, OTLP-plus-console otherwise |
| `failure_log_dir` | `str` | `None` | Volume/local directory for durable failure JSONL records |
| `failure_min_level` | `int \| str` | `ERROR` | Log threshold routed to synchronous OTLP plus Volume when `failure_log_dir` is set |
| `privacy` | `str` | `None` | `safe` disables SQL text and paths; `full` enables them; default follows config |
| `capture_sql_text` / `capture_paths` | `bool` | `None` | Direct privacy overrides |
| `capture_plan_fingerprint` / `capture_plan_literal_fingerprint` | `bool` | `None` | Direct plan fingerprint overrides |
| `sample_rate` | `float` | `1.0` | Driver-side Spark action span sample rate from `0.0` to `1.0` |
| `max_spans_per_session` | `int` | `None` | Optional cap for driver-side Spark action spans in the instrumented session |
| `max_attribute_bytes` | `int` | `None` | Optional byte limit for string span attributes |
| `config` | `OtelConfig` | `None` | Explicit config object; routing kwargs can still override destination tables |

Thread-safe. Session-recreation safe — call again with a new session to reinstall.

### `explain_config(spark_session, *, ...) -> InstrumentationPlan`

Resolve the same configuration knobs as `instrument()` without side effects. It does not patch Spark, create tables, configure providers, or send telemetry.

### `InstrumentationPlan`

Resolved setup preview returned by `explain_config()`.
Use `.as_dict()` for a plain dictionary. Fields include `endpoint`, `protocol`,
`service_name`, `tables`, `signals`, `auth_mode`, `create_spans`,
`create_tables`, `validation_probe`, `exporter`, `console`, `privacy`, signal
capture flags, span budget, `failure_log_routing`, `runtime_surface`,
`backend_otel_detected`, and `config_resolution`.

With `console=True`, `instrument()` still patches Spark actions and Connect
where applicable, and configures stdout console exporters for enabled Python
signals. Console output is JSONL-style: one compact JSON object per exported
span/log record and one compact JSON object per metric export cycle.

```python
from pyspark_otel import instrument

instrument(spark, console=True)
spark.sql("SELECT 1").collect()
```

Console mode can coexist with normal export:

```python
instrument(spark, destination="main.otel", console=True)
```

### `FailureLogRoutingPlan`

Typed failure-log routing preview attached to `InstrumentationPlan`.
Use `.as_dict()` when serializing a plan.

Fields:

- `enabled`: whether log export is enabled for the resolved signal set
- `normal`: route for logs below the failure threshold
- `failure`: routes for logs at or above the failure threshold
- `failure_log_dir`: durable Volume/local JSONL path, if configured
- `failure_min_level`: resolved threshold name

### `uninstrument(spark_session=None) -> None`

Restore original methods and remove gRPC interceptor.

`instrument()` and standalone setup APIs return handles with `close()` /
`shutdown()` and context-manager support. Closing the handle releases the same
instrumentation owned by the matching `uninstrument*` / `unconfigure*` function.

### `instrument_delta(*, create_spans=True) -> bool`

Patch Delta Lake's optional Python API (`delta.tables`) when it is available. This is called automatically by `instrument(spark)` when Delta is importable. It returns `True` when Delta classes were found and patched, or `False` when Delta Lake is not installed.

Patched execution surfaces include:

- `DeltaTable.delete`, `update`, `vacuum`, `history`, `detail`, `convertToDelta`, `forPath`, `forName`, `isDeltaTable`, `upgradeTableProtocol`, `restoreToVersion`, `restoreToTimestamp`
- `DeltaMergeBuilder.execute`
- `DeltaTableBuilder.execute`
- `DeltaOptimizeBuilder.executeCompaction`, `executeZOrderBy`

Builder factory methods such as `DeltaTable.merge()`, `DeltaTable.create()`, and `DeltaTable.optimize()` are patched only to carry operation context into the eventual builder execution span.

### `uninstrument_delta() -> None`

Restore methods patched by `instrument_delta()`.

---

## `pyspark_otel.startup` — Databricks Startup Bootstrap

### `install(*, destination=None, endpoint=None, service_name=None, create_spans=None, create_tables=True, validation="off", console=False, export_interval_millis=None, config=None, signals=None, privacy=None, capture_sql_text=None, capture_paths=None, sample_rate=None, max_spans_per_session=None, max_attribute_bytes=None, failure_log_dir=None, failure_min_level=None, ...) -> None`

Install the higher-level Databricks startup bootstrap used by the Serverless
companion wheel.

Use this for `.pth`-based startup hooks in Databricks Serverless environments.
It installs internal hooks that instrument already-created sessions and future
Spark builders.

---

## `pyspark_otel.config` — Configuration Models

### `OtelConfig` *(frozen dataclass)*

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `endpoint` | `str` | `""` | OTLP endpoint URL |
| `profile` | `str` | `""` | Databricks SDK/CLI profile for endpoint and native auth |
| `protocol` | `str` | `""` | `"http/protobuf"` or `"grpc"` |
| `service_name` | `str` | `""` | OTel service name |
| `headers` | `Mapping[str, str]` | `{}` | Additional OTLP headers |
| `tables` | `DatabricksTables` | `DatabricksTables()` | UC table names for signals |
| `auth` | `OtelAuthConfig` | `OtelAuthConfig()` | Auth configuration |
| `transport` | `OtlpTransportConfig` | `OtlpTransportConfig()` | Compression, timeout, and TLS settings |
| `extra_exporters` | `tuple[OtlpExporterDestination, ...]` | `()` | Additional OTLP fan-out destinations |

#### Class Methods

- **`OtelConfig.for_unity_catalog(catalog, schema, ...)`** — Build config targeting Databricks UC tables.
- **`OtelConfig.for_otel_endpoint(*, endpoint, ...)`** — Build config targeting a generic OTLP endpoint.

### `OtelAuthConfig` *(frozen dataclass)*

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `mode` | `str` | `""` | Auth mode: `"oauth"`, `"bearer"`, `"basic"`, `"native"`, `"custom"`, `"none"` |
| `client_id` | `str` | `""` | OAuth client ID |
| `client_secret` | `str` | `""` | OAuth client secret |
| `token` | `str` | `""` | Static bearer token |
| `token_url` | `str` | `""` | OAuth token endpoint |
| `scopes` | `str` | `""` | OAuth scopes |
| `basic_username` | `str` | `""` | Basic auth username |
| `basic_password` | `str` | `""` | Basic auth password |
| `headers` | `Mapping[str, str]` | `{}` | Additional auth headers |

### `DatabricksTables` *(frozen dataclass)*

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `traces` | `str` | `""` | Fully-qualified UC table for traces |
| `logs` | `str` | `""` | Fully-qualified UC table for logs |
| `metrics` | `str` | `""` | Fully-qualified UC table for metrics |

- **`DatabricksTables.from_catalog_schema(catalog, schema, ...)`** — Build from catalog + schema prefix.
- **`validate(require_all=False)`** — Validate UC table name format.

### `OtlpTransportConfig` *(frozen dataclass)*

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `compression` | `str` | `""` | OTLP compression: `none`, `gzip`, or `deflate` |
| `timeout` | `float \| None` | `None` | Export timeout in seconds |
| `certificate_file` | `str` | `""` | CA certificate path |
| `client_key_file` | `str` | `""` | Client key path for mTLS |
| `client_certificate_file` | `str` | `""` | Client certificate path for mTLS |

### `OtlpExporterDestination` *(frozen dataclass)*

Additional OTLP destination for fan-out export.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `endpoint` | `str` | `""` | Collector/backend OTLP endpoint |
| `protocol` | `str` | `"http/protobuf"` | `"http/protobuf"` or `"grpc"` |
| `headers` | `Mapping[str, str]` | `{}` | Destination-specific headers |
| `signals` | `tuple[str, ...]` | `("traces", "metrics", "logs")` | Signals sent to this destination |

### Utility Functions

- **`coalesce_str(*values, default="")`** — Return the first non-empty stripped string.
- **`parse_otlp_headers(raw)`** — Parse comma-separated `key=value` header string.
- **`otlp_signal_endpoint(endpoint, signal)`** — Append `/v1/{signal}` if not already present.

---

## `pyspark_otel.hooks` — Generated Telemetry Customization

### `configure_instrumentation_hooks(hooks=None, *, span_filter=None, span_hook=None, attribute_filter=None) -> InstrumentationHooks`

Set process-wide hooks used by future instrumentation calls.

- `span_filter(name, attrs, context) -> bool`: return `False` to skip creating a generated span.
- `attribute_filter(key, value, context) -> bool`: return `False` to drop a generated span attribute.
- `span_hook(span, attrs, context) -> None`: mutate or enrich a span after creation.

Hook exceptions are best-effort and do not fail user workload code.

### `reset_instrumentation_hooks() -> None`

Clear configured process-wide hooks.

See [Customization Hooks](customization-hooks.md) for examples.

---

## `pyspark_otel.udf` — Executor-Side UDF Tracing

### `get_udf_trace_context() -> Optional[str]`

Read the W3C `traceparent` from `TaskContext` inside a UDF on an executor. Works in both classic and Spark Connect mode.

### `trace_headers() -> Dict[str, str]`

Return HTTP headers (`traceparent`, optionally `tracestate`) for propagating trace context from a UDF to downstream services.

```python
@udf("string")
def call_api(row_id):
    import requests
    return requests.get(f"https://api/{row_id}", headers=trace_headers()).text
```

### `traced_udf(returnType, span_name=None, *, sample_rate=None, max_spans_per_task=None, root_on_missing_parent=None)`

Decorator: wraps a scalar UDF to create a child span on the executor.

```python
@traced_udf("string")
def enrich(value):
    return value.upper()
```

### `traced_pandas_udf(returnType, functionType=None, span_name=None, *, sample_rate=None, max_spans_per_task=None, root_on_missing_parent=None)`

Decorator: wraps a pandas UDF to create a span per batch invocation. Records `spark.udf.batch.size` automatically.

### `traced_map_in_pandas(fn, span_name=None, *, sample_rate=None, max_spans_per_task=None, root_on_missing_parent=None)`

Wrap a `mapInPandas` function to create one span per iterator invocation. Records `spark.udf.batch.count` and `spark.udf.batch.size`.

```python
out = df.mapInPandas(traced_map_in_pandas(my_fn), schema=df.schema)
```

### `traced_apply_in_arrow(fn, span_name=None, *, sample_rate=None, max_spans_per_task=None, root_on_missing_parent=None)`

Wrap an `applyInArrow` function to create a span per invocation. Supports both 1-arg `(data)` and 2-arg `(key, data)` signatures.

### UDF Configuration

All UDF tracing options can be set via Spark conf or environment variables:

| Spark Config | Env Variable | Default | Description |
|---|---|---|---|
| `spark.otel.udf.trace.enabled` | `PYSPARK_OTEL_UDF_TRACE_ENABLED` | `true` | Enable/disable UDF tracing |
| `spark.otel.udf.trace.sample.rate` | `PYSPARK_OTEL_UDF_TRACE_SAMPLE_RATE` | scalar `0.01`, batch `1.0` | Sampling rate `[0.0, 1.0]` |
| `spark.otel.udf.trace.max.spans.per.task` | `PYSPARK_OTEL_UDF_TRACE_MAX_SPANS_PER_TASK` | `1000` | Per-task span cap |
| `spark.otel.udf.trace.root.on.missing_parent` | `PYSPARK_OTEL_UDF_TRACE_ROOT_ON_MISSING_PARENT` | `false` | Create root spans when no parent context |
| `spark.otel.udf.trace.record.batch.size` | `PYSPARK_OTEL_UDF_TRACE_RECORD_BATCH_SIZE` | `true` | Record batch sizes as span attributes |

---

## `pyspark_otel.connect` — Spark Connect gRPC Interceptor

### `instrument_connect(spark_session) -> Optional[ConnectInterceptor]`

Install a gRPC interceptor on the Spark Connect channel. Captures operation IDs, execution metrics, wall-clock timing, and Databricks-specific response headers.

Provider setup is handled externally by `auto.instrument()` or the standalone `configure_*_export()` functions. `instrument_connect` only installs the Connect gRPC interceptor. Returns `None` when `grpcio` is unavailable, the session is not a Connect session, or the interceptor is already installed.

### `uninstrument_connect(spark_session) -> None`

Remove the gRPC interceptor and restore the original Connect channel/stub.

### Provider Setup

`instrument_connect` does not resolve Spark config or environment variables. Use `instrument()`, `auto.instrument()`, or the standalone `configure_*_export()` helpers to configure providers before installing the interceptor.

---

## `pyspark_otel.streaming` — Structured Streaming Listener

### `instrument_streaming(spark_session, *, destination=None, endpoint=None, service_name=None, config=None, create_tables=True, validation="off", signals=None, emit_logs=True, emit_metrics=True, emit_spans=True, console=False) -> OtelHandle`

Register a Python `StreamingQueryListener` that emits query lifecycle logs, metrics, and optional per-batch spans through the shared OTLP configuration path.

### `uninstrument_streaming(spark_session) -> None`

Remove the registered streaming listener from the session.

---

## `pyspark_otel.trace_export` — OTLP Trace Export

### `configure_trace_export(spark_session=None, *, destination="", traces_table="otel_spans", create_tables=True, validation="off", config=None, endpoint="", profile="", service_name="spark", console=False) -> OtelHandle`

Configure global OTel tracing API calls to export spans through OTLP using either HTTP/protobuf or gRPC, depending on resolved config.

For non-Spark code outside Databricks:

```python
from opentelemetry import trace
from pyspark_otel.trace_export import configure_trace_export

configure_trace_export(destination="main.otel", profile="DEFAULT", service_name="my-app")
tracer = trace.get_tracer("my-app")
```

For stdout-only tracing:

```python
configure_trace_export(console=True, service_name="my-app")
```

`destination="catalog.schema"` resolves to `catalog.schema.otel_spans`.
For a full custom table path, pass `traces_table="catalog.schema.table"`.

### `unconfigure_trace_export() -> None`

Shut down the current trace exporter pipeline.

---

## `pyspark_otel.metric_export` — OTLP Metric Export

### `configure_metric_export(spark_session=None, *, destination="", metrics_table="otel_metrics", create_tables=True, validation="off", config=None, endpoint="", profile="", service_name="spark", export_interval_millis=60000, console=False) -> OtelHandle`

Configure global OTel metrics API calls to export metrics through OTLP using either HTTP/protobuf or gRPC.

`destination="catalog.schema"` resolves to `catalog.schema.otel_metrics`.
For a full custom table path, pass `metrics_table="catalog.schema.table"`.
If `unconfigure_metric_export()` is called concurrently while configuration is still in progress, setup is cancelled,
the partially built provider is shut down, and `configure_metric_export()` raises `RuntimeError`.

### `unconfigure_metric_export() -> None`

Shut down the current metric exporter pipeline.

## `pyspark_otel.sdp` — SDP Pipeline Tracing

### `instrument_sdp(*, destination="", traces_table="", metrics_table="", logs_table="", endpoint="", service_name="sdp-pipeline", auth_headers=None, create_tables=True, validation="off", signals=None, max_allowable_consecutive_failures=None, max_events_per_update=50000, config=None, instrument_streaming=True, streaming_emit_logs=True, streaming_emit_spans=True, heartbeat_interval_s=60, console=False) -> OtelHandle`

Register an event hook inside a running SDP (Serverless Data Pipeline) that reconstructs OTel traces from pipeline events. Emits a trace hierarchy:

```
sdp.pipeline.update {update_id}        (root span)
  +-- sdp.flow {catalog.schema.table}  (child span per flow)
```

By default logs are enabled when `destination` is provided. Traces and metrics are enabled only when you provide their table names explicitly or pass them via `config=`.

### `stop_sdp() -> None`

Flush pending spans and shut down the SDP event handler.

---

## `pyspark_otel.log_export` — OTLP Log Export

### `configure_log_export(spark_session=None, *, destination="", logs_table="otel_logs", create_tables=True, validation="off", config=None, endpoint="", profile="", service_name="spark", logger_name=None, level=logging.INFO, failure_log_dir=None, failure_min_level=None, console=False) -> OtelHandle`

Bridge Python `logging` to OTLP export. Attaches an OTel `LoggingHandler` to the root logger (or a named logger). Log records are exported as OTLP log records.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `spark_session` | `SparkSession` | `None` | For config/auth auto-detection and table creation |
| `destination` | `str` | `""` | UC schema shorthand |
| `logs_table` | `str` | `"otel_logs"` | UC logs table name |
| `create_tables` | `bool` | `True` | Create the UC table if it doesn't exist |
| `validation` | `str` | `"off"` | `"off"`, `"warn"`, or `"raise"` for setup validation |
| `config` | `OtelConfig` | `None` | Explicit config |
| `endpoint` | `str` | `""` | OTLP endpoint |
| `profile` | `str` | `""` | Databricks CLI/SDK profile for endpoint and native auth |
| `service_name` | `str` | `"spark"` | OTel service name |
| `logger_name` | `str` | `None` | Logger to attach to (`None` = root) |
| `level` | `int` | `logging.INFO` | Minimum log level to export |
| `failure_log_dir` | `str` | `None` | Volume/local directory for durable failure JSONL records |
| `failure_min_level` | `int \| str` | `ERROR` | Threshold routed to synchronous OTLP plus Volume when `failure_log_dir` is set |
| `console` | `bool` | `False` | Also write exported logs to stdout as JSONL; console-only when no OTLP routing is configured |

`destination="catalog.schema"` resolves to `catalog.schema.otel_logs`.
For a full custom table path, pass `logs_table="catalog.schema.table"`.

By default logs use the OTel SDK batch processor. With `failure_log_dir`, records
below `failure_min_level` stay batched, while records at or above the threshold
are exported synchronously to OTLP and written to the durable Volume/local path.

### `unconfigure_log_export() -> None`

Remove the OTLP log handler and shut down the LoggerProvider.

---

## `pyspark_otel.cloudwatch` — CloudWatch OTLP Logs

### `configure_cloudwatch_log_export(spark_session=None, *, service_credential, region, log_group, log_stream, service_name="spark", logger_name=None, level=logging.INFO, validation="off", timeout=None, dbutils=None, boto3_session=None) -> CloudWatchLogExportHandle`

Export Python `logging` records directly to CloudWatch Logs over OTLP HTTP.
Requests are signed with AWS SigV4 using a Databricks Unity Catalog service
credential.

`boto3`/`botocore` are optional package dependencies and must be present in the
Databricks environment that calls this helper. `validation="raise"` verifies
the target log stream before installing the logging handler.

### `ensure_cloudwatch_log_destination(client, *, log_group, log_stream) -> None`

Create the CloudWatch log group and stream idempotently.

### `wait_for_cloudwatch_log_event(client, *, log_group, log_stream, marker, ...) -> dict`

Poll CloudWatch Logs until a marker appears in the configured stream.

### `unconfigure_cloudwatch_log_export() -> None`

Remove the CloudWatch log handler and shut down the LoggerProvider.

---

## `pyspark_otel.resource` — Resource Detection & Serialization

### `DatabricksResourceDetector(spark_session=None)`

Auto-detect Databricks environment attributes from Spark conf, env vars, and the Databricks SDK.
APIs that accept caller-provided resource attributes let those values override package defaults such as
`telemetry.sdk.name`; package attribution is also sent in OTLP headers.

- **`detect() -> Resource`** — Return an OTel `Resource` with detected attributes.
- **`detect_attributes() -> dict[str, str]`** — Return raw attribute dict.

### `SerializableResource`

Pickle/JSON-safe wrapper for OTel `Resource` objects.

- **`from_resource(resource) -> SerializableResource`**
- **`to_resource() -> Resource`**
- **`to_json() -> str`** / **`from_json(json_str) -> SerializableResource`**
- **`to_pickle() -> bytes`** / **`from_pickle(bytes) -> SerializableResource`**
- **`to_dict() -> dict`** / **`from_dict(data) -> SerializableResource`**
- **`attributes`** — Property returning attribute dict copy.

---

## `pyspark_otel.tables` — UC Table Management

### `ensure_table(spark_session, catalog, schema, table, signal, *, schema_version="v2") -> str`

Create a single OTLP UC table if it doesn't exist. `signal` is `"logs"`, `"traces"`/`"spans"`, or `"metrics"`. Only `schema_version="v2"` is supported. Returns the fully-qualified table name.

### `ensure_otel_tables(spark_session, catalog, schema, *, logs_table="otel_logs", traces_table="otel_spans", metrics_table="otel_metrics", schema_version="v2") -> dict[str, str]`

Create all three OTLP UC tables. Only `schema_version="v2"` is supported. Returns dict mapping signal name to FQ table name.

Tables use the official Databricks OTLP v2 schema (`USING DELTA`, `otel.schemaVersion = v2`).

---

## `pyspark_otel.logging_config` — Package Log Level

### `configure_logging(level=None) -> None`

Set the log level on the `pyspark.otel` logger hierarchy (controls pyspark-otel's own logs, not application log export).

Resolution order:
1. `level` argument (e.g. from `spark.otel.python.log.level`)
2. `PYSPARK_OTEL_LOG_LEVEL` environment variable
3. Falls back to `WARNING`
