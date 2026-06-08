# pyspark-otel

OpenTelemetry instrumentation for PySpark on Databricks classic, Spark Connect,
Serverless, SDP, and open-source Spark. Export traces, logs, and metrics to
Databricks UC OTLP tables or to a generic OTLP collector.

## Install

Python 3.10+ is required. The Spark runtime is provided by your environment; the
package is intended for PySpark 3.5+ and Databricks Connect / Serverless
runtimes.

Install the release wheel from your artifact store:

```bash
pip install /path/to/pyspark_otel-<version>-py3-none-any.whl
```

For generic OTLP gRPC collectors, install the optional gRPC exporter too:

```bash
pip install /path/to/pyspark_otel-<version>-py3-none-any.whl 'opentelemetry-exporter-otlp-proto-grpc>=1.20,<2.0'
```

If your package index publishes `pyspark-otel`, the equivalent commands are:

```bash
pip install pyspark-otel
pip install 'pyspark-otel[grpc]'
```

Optional extras keep the default install small:

```bash
pip install 'pyspark-otel[grpc]'          # generic OTLP gRPC collectors
pip install 'pyspark-otel[databricks]'    # local Databricks SDK/CLI profile auth
pip install 'pyspark-otel[spark]'         # local open-source Spark examples
pip install 'pyspark-otel[connect]'       # Databricks Connect client workloads
pip install 'pyspark-otel[all-exporters]' # gRPC + ZeroBus exporters, no Spark runtime
```

## Recommended Setup

Use `instrument()` unless you have a reason to configure one signal manually:

```python
from pyspark_otel import instrument

otel = instrument(spark, destination="main.otel")
```

`destination` is a UC schema shorthand. The default tables are:

- `main.otel.otel_spans`
- `main.otel.otel_logs`
- `main.otel.otel_metrics`

On Databricks, the workspace OTLP endpoint and native auth are detected from the
runtime. On Spark Connect and Serverless, Python is the instrumentation point, so
`instrument()` creates Python-side spans by default. On classic clusters with the
JVM listener already configured, it defaults to propagation-only to avoid double
Spark telemetry.

Common knobs:

```python
instrument(spark, destination="main.otel", signals=("traces", "logs"))
instrument(spark, destination="main.otel", validation="warn")   # best-effort probe
instrument(spark, destination="main.otel", validation="raise")  # fail setup on probe failure
instrument(spark, destination="main.otel", privacy="safe")
instrument(spark, destination="main.otel", sample_rate=0.1, max_spans_per_session=1000)
instrument(spark, console=True)  # stdout JSONL console exporters, no OTLP endpoint required
instrument(spark, destination="main.otel", console=True)  # UC/OTLP plus stdout JSONL
```

Preview the resolved plan without patching Spark, creating tables, or probing
OTLP:

```python
from pyspark_otel import explain_config

plan = explain_config(spark, destination="main.otel", signals="traces,logs")
print(plan.as_dict())
print(plan.config_resolution["sources"])
```

For stdout notebook debugging, use `console=True`. This patches Spark the same
way as normal instrumentation and writes Python traces, logs, and metrics as
single-line JSON records. With no destination or endpoint it is console-only;
with `destination=` or `endpoint=`, console export runs alongside UC/OTLP export:

```python
from pyspark_otel import instrument

instrument(spark, console=True)
spark.sql("SELECT 1").collect()
```

## Failure Forensics

For jobs where terminal errors matter more than batching efficiency, route
`ERROR` and higher Python logs through both synchronous OTLP and a durable Volume
JSONL sink:

```python
from pyspark_otel import instrument

instrument(
    spark,
    destination="main.otel",
    signals=("traces", "logs"),
    failure_log_dir="/Volumes/main/otel/failure_logs",
    failure_min_level="ERROR",
)
```

Logs below the threshold stay on the normal batched OTLP path. Logs at or above
the threshold are exported synchronously and written to the Volume. Process
failures use the same package-owned failure path when `failure_log_dir` is set.

Dry-run the routing:

```python
plan = explain_config(
    spark,
    destination="main.otel",
    signals="logs",
    failure_log_dir="/Volumes/main/otel/failure_logs",
)
print(plan.failure_log_routing.as_dict())
```

## When To Use Other APIs

| Need | API |
| --- | --- |
| One setup for Spark actions, logs, metrics, and traces | `instrument()` |
| Configure only Python logs outside Spark auto-instrumentation | `configure_log_export()` |
| Configure only spans or metrics in non-Spark Python code | `configure_trace_export()`, `configure_metric_export()` |
| Register a classic `StreamingQueryListener` | `instrument_streaming()` |
| Instrument Databricks Serverless Data Pipelines | `instrument_sdp()` |
| Add spans inside UDFs | `traced_udf()`, `traced_pandas_udf()`, `traced_map_in_pandas()` |
| Add Model Serving spans/logs/metrics | `instrument_model_serving()` |
| Write local/Volume JSONL logs without OTLP | `configure_volume_log_export()` |

## Serverless Autostart

The main `pyspark-otel` wheel is the runtime SDK. To enforce `instrument()` for
every Databricks Serverless session, add the companion startup wheel only to
Serverless base environments:

```text
databricks-serverless-otel-startup
```

That wheel installs a `.pth` bootstrap which calls:

```python
from pyspark_otel.startup import install

install()
```

Export routing still comes from normal `pyspark-otel` settings such as
`spark.otel.*`, `PYSPARK_OTEL_DATABRICKS_DESTINATION`, or explicit user code. To
disable the bootstrap without rebuilding the environment, set
`PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED=1`.

## Standalone Exporters

For non-Spark Python code running outside Databricks, configure a single global
provider directly. `profile` uses the Databricks SDK/CLI profile:

```python
from opentelemetry import trace
from pyspark_otel.trace_export import configure_trace_export

configure_trace_export(
    destination="main.otel",
    profile="DEFAULT",
    service_name="my-app",
)

tracer = trace.get_tracer("my-app")
```

For all-signal standalone export, `destination` must be a schema. Use explicit
`traces_table=`, `logs_table=`, and `metrics_table=` when each signal needs a
custom table path.

## Generic OTLP Collectors

Use `endpoint=` for generic OTLP collectors:

```python
from pyspark_otel import instrument

instrument(
    spark,
    endpoint="grpc://otel-collector.internal:4317",
    service_name="my-spark-job",
    signals=("traces", "metrics"),
)
```

For HTTP/protobuf, use an HTTPS endpoint:

```python
instrument(
    spark,
    endpoint="https://otel-collector.internal:4318",
    service_name="my-spark-job",
)
```

For standard OTel environment variables, per-signal endpoints, TLS, compression,
and fan-out routing, see [Generic OTel Interop](docs/otel-interop.md).

## Structured Streaming

For classic Spark and other runtimes that expose `StreamingQueryListener`,
register the Python streaming listener:

```python
from pyspark_otel.streaming import instrument_streaming

instrument_streaming(spark, destination="main.otel")
```

This captures query lifecycle events plus batch throughput, state store stats,
watermark, source offsets, and sink details. On Spark Connect and Serverless,
there is no `StreamingQueryListener`; use `instrument()` for Spark action tracing.

## Model Serving

For Databricks Model Serving endpoints, prefer endpoint-owned `telemetry_config`
to write to UC OTLP tables, then instrument the model code:

```python
from pyspark_otel.model_serving import instrument_model_serving, traced_model_serving_predict

otel = instrument_model_serving(service_name="fraud-model")
meter = otel.meter(__name__)
prediction_counter = meter.create_counter("prediction_count", unit="1")

def predict(model_input):
    with traced_model_serving_predict(otel, model_input, span_name="model.predict") as (features, span):
        span.set_attribute("model.input.rows", len(model_input))
        otel.log("prediction received", attributes={"model.input.rows": len(model_input)})
        prediction_counter.add(1)
        return features
```

Databricks Model Serving does not pass arbitrary inbound HTTP headers to
`predict()`. To propagate W3C trace context from a caller, add optional
`_otel_traceparent`, `_otel_tracestate`, and `_otel_baggage` fields to the
request payload and MLflow model signature.

## Table Setup

`instrument()` and the standalone exporters can create UC tables. To create all
three tables explicitly:

```python
from pyspark_otel.tables import ensure_otel_tables

ensure_otel_tables(spark, catalog="main", schema="otel")
```

Tables use the Databricks OTLP schema with `otel.schemaVersion = v2`.

## Demos And Docs

- [Simple workload examples](examples/simple_workloads/README.md)
- [Databricks Python demo](examples/databricks/README.md)
- [Open-source Spark example](examples/open_source/README.md)
- [Setup decision tree](docs/setup-decision-tree.md)
- [Troubleshooting](docs/troubleshooting.md)
- [Generic OTel interop](docs/otel-interop.md)
- [Customization hooks](docs/customization-hooks.md)
- [Optional dependencies](docs/optional-dependencies.md)
- [Generated config reference](docs/generated/config-reference.md)
- [Python guide](docs/python-guide.md)
- [API reference](docs/api-reference.md)
- [Query guide](docs/query-guide.md)
- [Repo demos](../demos/README.md)

## Repo Quality Gates

Use these before changing instrumentation lifecycle code:

```bash
python scripts/check_compute_matrix.py
python scripts/summarize_release_gates.py
python scripts/generate_config_reference.py --check docs/generated/config-reference.md
python -m pytest tests/test_telemetry_contract_golden.py tests/test_repo_quality_gates.py -q
```

`check_compute_matrix.py` reports which Classic, Connect, Serverless, SDP, and
local OSS Spark gates are ready in the current environment and which runtime
dependencies or environment variables are missing.
