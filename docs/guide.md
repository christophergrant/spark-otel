# spark-otel Guide

Everything beyond the README quick start.

## Setup on Databricks classic compute

### Init script + cluster config

The Databricks init script installs the JVM assembly JAR and Python wheel, then writes a driver overlay config under `/databricks/driver/conf/*.conf` so listener registration survives runtime rewrites. It only registers JVM listeners after the JAR is installed; if the artifact is missing, the cluster starts without JVM telemetry instead of failing on a missing listener class. Set `OTEL_FAIL_FAST=true` on the init script environment when release setup should fail on missing artifacts.

Build those release assets locally, or download them from [GitHub Releases](https://github.com/christophergrant/spark-otel/releases) when assets are available. The Python wheel is not on PyPI yet, and the JVM artifacts are not published to Maven coordinates yet.

Minimal Spark config:

```properties
spark.otel.databricks.destination       my_catalog.otel
```

The OTLP endpoint is auto-detected from `spark.databricks.workspaceUrl`, and the standard v2 tables are derived automatically as:
- `my_catalog.otel.otel_spans`
- `my_catalog.otel.otel_logs`
- `my_catalog.otel.otel_metrics`

### Authentication

On the Databricks workspace OTLP endpoint, spark-otel attempts native Databricks auth first. That is the default path.

If native auth is unavailable or you are exporting to another backend, configure explicit OAuth:

1. Create a service principal in **Admin Settings > Service Principals**
2. Generate an OAuth secret via the API
3. Store it in a secret scope: `databricks secrets put-secret <scope> oauth-client-secret`
4. Add to Spark config:
   ```properties
   spark.otel.auth.client.id       <application-id>
   spark.otel.auth.client.secret   {{secrets/<scope>/oauth-client-secret}}
   ```

### UC tables

Tables are auto-created by the Databricks OTLP endpoint on first write. Or create them yourself:
```python
from pyspark_otel.tables import ensure_otel_tables
ensure_otel_tables(spark, catalog="my_catalog", schema="otel")
```

## What gets captured

### Traces (spans)
```
SQL Query                   (execution ID, physical plan, Photon coverage)
  +-- Job                   (job ID)
       +-- Stage            (stage name, task count, SQL metrics)
            +-- Task        (shuffle/IO/spill metrics, GC time, duration)
```

### Metrics
Job/stage/task duration histograms, shuffle bytes, input/output bytes, disk spill, executor count, streaming rates, Kafka lag, host CPU/memory/disk/network.

### Logs
Application lifecycle, per-task completion, SQL success/failure, streaming progress, catalog DDL events. Optional: thread dumps, heap histograms, Spark framework WARN+ logs, DataFrame.observe() metrics.

## Task instrumentation modes

| Mode | What happens | When to use |
|------|-------------|-------------|
| `logs` | Log record per task with metrics | Production (default) |
| `hybrid` | Logs + spans for outlier tasks | Debugging performance |
| `full` | Span for every task | Deep investigation only |

Hybrid learns what "normal" looks like per stage and only creates spans for outliers.

## SparkPlugins

**Host metrics** — CPU, memory, disk I/O, network, PSI from `/proc`:
```
spark.plugins               com.databrickslabs.otel.spark.host.HostMetricsPlugin
spark.otel.host.enabled     true
```

**Log forwarding** — Spark framework WARN+ logs as OTel log records:
```
spark.plugins               com.databrickslabs.otel.spark.OtelLogPlugin
```

**Executor task spans** — per-task spans from the executor side:
```
spark.plugins               com.databrickslabs.otel.spark.executor.OtelTaskPlugin
spark.otel.executor.spans.enabled   true
```

## JVM diagnostics

Periodic thread dumps and heap histograms:
```
spark.otel.diag.enabled     true
spark.otel.diag.interval    120
```

## Python features

### Trace context propagation
```python
from pyspark_otel import traced_spark

with traced_spark(spark, "etl.transform"):
    spark.sql("SELECT ...").collect()
# Spark jobs appear as children of your Python span
```

### UDF tracing
```python
from pyspark_otel import traced_udf, trace_headers

@traced_udf("string")
def call_api(x):
    headers = trace_headers()  # {"traceparent": "00-..."}
    return requests.get(f"https://api.example.com/{x}", headers=headers).text
```

Also: `traced_pandas_udf`, `traced_map_in_pandas`, `traced_apply_in_arrow`.

### Log export
```python
from pyspark_otel.log_export import configure_log_export

configure_log_export(spark, catalog="my_catalog", schema="otel", create_tables=True)
```

### SDP pipelines
```python
from pyspark_otel import instrument_sdp

instrument_sdp(
    endpoint="https://<workspace>.cloud.databricks.com/api/2.0/otel",
    service_name="my-pipeline",
    traces_table="catalog.schema.otel_spans",
    metrics_table="catalog.schema.otel_metrics",
)
```

### Streaming
```python
from pyspark_otel import instrument_streaming
instrument_streaming(spark)
```

## Troubleshooting

**No data:** Check driver logs for `OTel SDK initialized`. Verify UC table names match exactly. The listener logs a health summary every 5 minutes.

**401/403 errors:** Confirm client ID/secret. Check secret scope syntax: `{{secrets/scope/key}}`.

**Data stops after ~1 hour:** Token refresh is automatic. Check if the SP secret was rotated.

**High overhead:** Use `task.mode=logs` (default). Disable signals you don't need.

## Building from source

```bash
make bootstrap-jvm          # Clone + patch + build OTel Java fork (~5 min, first time only)
make assembly-jvm            # Build listener JAR
make test-jvm                # Run 292 JVM tests
cd python && uv run pytest   # Run 156 Python tests
```

The JVM build depends on a patched OpenTelemetry Java SDK. `bootstrap-jvm` handles this automatically — see [third_party/patches/opentelemetry-java/README.md](../third_party/patches/opentelemetry-java/README.md).

## Architecture

Three instrumentation paths, one per compute model:

**Classic (JVM listener):** Spark events → dedicated processing thread → SpanManager (SQL→Job→Stage→Task hierarchy) → OTLP export

**Connect/Serverless (Python gRPC interceptor):** SparkSession.client._channel → ConnectInterceptor → per-operation spans with metrics → OTLP export

**SDP (Python event hook):** Pipeline events → update/flow spans with row counts, quality stats, progress checkpoints → OTLP export

Design principles:
- Dedicated processing thread — OTel work never blocks Spark's listener bus
- All exports are async and batched — zero inline overhead
- Full dependency shading — no classpath conflicts
- Adaptive task sampling uses Welford's online algorithm for real-time outlier detection
