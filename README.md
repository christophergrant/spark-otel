# spark-otel

OpenTelemetry for Databricks workloads. Export logs, traces, and metrics from Python jobs, notebooks, Spark, Structured Streaming, SDP pipelines, Model Serving, and Apps to Databricks Unity Catalog tables or any OpenTelemetry-compatible backend.

If you know Databricks but not OpenTelemetry, use this mental model:
- `logs` are your normal log lines, but with Databricks runtime context attached
- `traces` are timelines of one run, request, pipeline update, serving prediction, or Spark action
- `spans` are the individual timed steps inside a trace
- `OTLP` is just the export protocol; most users never need to think about it

Most users should start with the Python package. Add the JVM Spark listener only when you need SQL, job, stage, and task detail from classic Spark clusters.

## Pick a path

| If you want to... | Start with | Works on |
|---|---|---|
| Export Python `logging` output to Databricks tables | `configure_log_export()` | Databricks classic, Connect, serverless, SDP notebooks |
| Trace `spark.sql()`, `collect()`, writes, and other actions | `instrument()` | Databricks classic, Connect, serverless, OSS Spark |
| Capture per-batch Structured Streaming telemetry | `instrument_streaming()` | Classic Spark / runtimes with `StreamingQueryListener` |
| Trace SDP pipeline updates and flows | `instrument_sdp()` | SDP pipelines |
| Instrument custom model-serving code | `instrument_model_serving()` | Databricks Model Serving |
| See SQL -> Job -> Stage -> Task hierarchy | JVM listener + Python SDK | Classic Databricks clusters |

## Demos

Use [python/examples/databricks](python/examples/databricks) for the canonical Databricks example bundle and [demos/README.md](demos/README.md) for demo storyboards.

- [Python Failure Forensics](demos/python_failure_forensics/README.md) for `configure_log_export()`, `instrument()`, `traced_spark()`, and UDF wrapper telemetry
- [SDP Pipeline Status](demos/sdp_pipeline_status/README.md) for `instrument_sdp()` and `instrument_streaming()` on DLT / Lakeflow / SDP pipelines
- [JVM Incident War Room](demos/jvm_incident_war_room/README.md) for the classic listener path, SQL -> job -> stage -> task hierarchy, and host evidence

The Databricks example bundle includes notebooks, an SDP/Lakeflow pipeline, a Databricks App, and a Model Serving example. Run it with the lifecycle wrapper in [python/examples/databricks/README.md](python/examples/databricks/README.md).

## 5-minute start: export Python logs

Works on any Databricks compute. No JAR, no init script, no cluster config.

Build the Python wheel from `python/`, or download `pyspark_otel-<version>-py3-none-any.whl` from [Releases](https://github.com/christophergrant/spark-otel/releases) when assets are available. The wheel is not on PyPI yet.

```python
%pip install /path/to/pyspark_otel-<version>-py3-none-any.whl
```

```python
from pyspark_otel.log_export import configure_log_export
import logging

configure_log_export(spark, destination="my_catalog.otel")

logger = logging.getLogger("etl")
logger.info("pipeline started")
logger.error("row validation failed")
```

By default, logs go to `my_catalog.otel.otel_logs`. Unsuffixed `otel_logs`, `otel_spans`, and `otel_metrics` tables are the v2 contract in this repo. The table is created automatically if needed.

Query them with SQL:

```sql
SELECT time, severity_text, body::string AS message
FROM my_catalog.otel.otel_logs
ORDER BY time DESC
LIMIT 20
```

On Databricks, `spark-otel` auto-detects the workspace OTLP endpoint and tries native auth first. For OSS Spark or a non-Databricks backend, pass an explicit `OtelConfig`; see [python/README.md](python/README.md).

## Export Python logs to a UC Volume

If you want JSONL files in a Databricks UC Volume instead of OTLP export, use the volume-backed logging handler:

```python
import logging
from pyspark_otel.volume_export import configure_volume_log_export

configure_volume_log_export("/Volumes/my_catalog/my_schema/my_volume")

logging.info("root logger works")
logging.getLogger("etl").info("named logger works too")
```

This writes atomic `logs-*.jsonl` files into the target directory. The path was smoke-tested on Databricks serverless against a real UC Volume.

## Add tracing

Same install, one more line:

```python
from pyspark_otel import instrument

instrument(spark, destination="my_catalog.otel")
```

This creates spans for `spark.sql()`, `collect()`, `save()`, and many other Spark actions:

```text
spark.sql  "SELECT * FROM customers WHERE region = 'us-west-2'"              1.2s
|
|  db.query.text:                SELECT * FROM customers WHERE region = 'us-west-2'
|  spark.connect.operation_id:   a3f7c2e1-...
|  spark.connect.total_rows:     48,231
|  spark.connect.duration_ms:    1,247
```

Group related work under a parent span when you want one trace for a whole pipeline step:

```python
from pyspark_otel import traced_spark

with traced_spark(spark, "etl.load_customers"):
    df = spark.sql("SELECT * FROM raw.customers")
    df.write.mode("overwrite").saveAsTable("clean.customers")
```

Logs emitted inside an active span automatically get `trace_id` and `span_id` for correlation.

On Connect and serverless, this is the main tracing path. On classic Databricks clusters, it gives you Python-side spans immediately; add the JVM listener below when you want SQL -> Job -> Stage -> Task detail.

For UDF tracing and the full API, see [python/README.md](python/README.md).

## Structured Streaming

For runtimes that expose `StreamingQueryListener`, one line adds per-batch logs, metrics, and spans:

```python
from pyspark_otel import instrument_streaming

instrument_streaming(spark, destination="my_catalog.otel")
```

```text
streaming.batch.orders_stream                                            1.2s
|
|  streaming.query.id:                        c7a3f1e2-...
|  streaming.batch.id:                        42
|  streaming.batch.num_input_rows:            8,412
|  streaming.batch.processed_rows_per_second: 7,010
|  streaming.batch.duration_ms:               1,200
|  streaming.duration.triggerExecution_ms:    1,180
|  streaming.duration.getBatch_ms:            340
|  streaming.state.0.numRowsTotal:            124,000
|  streaming.state.0.memoryUsedBytes:         8,388,608
|  streaming.sink.description:                DeltaSink[/mnt/...]
```

## SDP pipelines

At the top of your pipeline notebook:

```python
from pyspark_otel import instrument_sdp

instrument_sdp(destination="my_catalog.otel")
```

Each update becomes a trace with child spans for individual flows, output rows, backlog, and source-code location.

## Advanced: JVM listener for classic Databricks clusters

Use this when you need the full Spark execution hierarchy that Python cannot see by itself: SQL execution IDs, physical plans, jobs, stages, tasks, shuffle metrics, spill, GC time, and lifecycle events.

1. Build the release assets locally, or download them from [Releases](https://github.com/christophergrant/spark-otel/releases) when assets are available. The Python wheel is not on PyPI yet, and the JVM artifacts are not published to Maven coordinates yet.
2. Upload the listener JAR, Python wheel, and init script to a UC Volume:

```bash
databricks fs cp otel-spark-listener-assembly.jar /Volumes/my_catalog/otel/spark-otel/
databricks fs cp pyspark_otel-0.1.0-py3-none-any.whl /Volumes/my_catalog/otel/spark-otel/
databricks fs cp scripts/install-databricks.sh /Volumes/my_catalog/otel/spark-otel/
```

3. Add the init script in the cluster UI:

`/Volumes/my_catalog/otel/spark-otel/install-databricks.sh`

The init script copies the JAR to the classpath and registers both listeners (`OtelSparkListener` and `OtelQueryExecutionListener`) via HOCON config injection — no need to set `spark.extraListeners` or `spark.sql.queryExecutionListeners` manually. It only writes listener config after the JAR is installed, so a missing artifact does not create a broken Spark listener classpath. Set `OTEL_FAIL_FAST=true` on the init script environment if setup should fail the cluster immediately.

4. Add Spark config in the cluster UI (4 lines):

```properties
spark.otel.databricks.destination            my_catalog.otel
spark.otel.exporter.zerobus.server.endpoint  <zerobus-server-endpoint>
spark.otel.auth.client.id                    <service-principal-client-id>
spark.otel.auth.client.secret                {{secrets/<scope>/oauth-client-secret}}
```

The exporter connector (`streaming_grpc`) is inferred from the ZeroBus endpoint, and the workspace URL is auto-derived. Tables `otel_spans`, `otel_logs`, and `otel_metrics` are created under the destination schema.

See [docs/quickstart-zerobus.ipynb](docs/quickstart-zerobus.ipynb) for a runnable notebook with sample queries.
For local OSS Spark validation with otelcol and Victoria backends, use [docs/local-oss-jvm.md](docs/local-oss-jvm.md).
For the opt-in release-gate matrix across local OSS, Classic, Connect, Serverless, and SDP, use [docs/release-validation.md](docs/release-validation.md).

Optional classic host and process metrics:

```properties
spark.plugins                               com.databrickslabs.otel.spark.host.HostMetricsPlugin
spark.otel.host.enabled                     true
spark.otel.host.interval                    10
spark.otel.host.shuffle.service.enabled     true
# Optional deeper counters:
spark.otel.host.disk.detailed.enabled       true
spark.otel.host.shuffle.service.detailed.enabled true
```

This adds node-level CPU, memory, disk, and network metrics from `/proc`, plus worker-side shuffle-service process metrics.

On Databricks classic, the shuffle service is typically hosted inside the `org.apache.spark.deploy.worker.Worker` JVM rather than a separate daemon. These metrics therefore target the worker process, not the executor JVM, and include `host.name`, `process.pid`, and `spark.shuffle.service.process.class`.

Default shuffle-service metrics:
- `spark.host.shuffle_service.cpu.utilization_percent`
- `spark.host.shuffle_service.memory.rss`
- `spark.host.shuffle_service.io.read.bytes_per_second`
- `spark.host.shuffle_service.io.write.bytes_per_second`
- `spark.host.shuffle_service.threads`
- `spark.host.shuffle_service.fds.open`

On the Databricks workspace OTLP endpoint, `spark-otel` first tries native Databricks auth. If native auth is unavailable or you are exporting to a different backend, set explicit auth:

```properties
spark.otel.auth.client.id               <application-id>
spark.otel.auth.client.secret           {{secrets/<scope>/oauth-client-secret}}
```

What you get:

```text
e2e.load_customers (Python)                                             10.2s
|
|- spark.sql (Python auto-span)                                          0.3s
|- sql.query 42 (JVM)                                                    6.0s
|  |  spark.sql.execution.id:     42
|  |  spark.sql.physical_plan:    PhotonScan parquet [...] -> PhotonFilter [...]
|  |  spark.sql.photon.enabled:   true
|  |
|  |- spark.job 7                                                        3.7s
|  |  |- spark.stage 12.0  "scan parquet customers"                      3.5s
|  |  |  |  spark.stage.num_tasks: 200
|  |  |  |  spark.sql.metric.number_of_output_rows: 48231
|  |  |  |
|  |  |  |- spark.task 1501                                              45ms
|  |  |  |     spark.executor.id:              2
|  |  |  |     spark.task.shuffle.read.bytes:  4,218,776
|  |  |  |     spark.task.input.bytes:         12,445,092
|  |  |  |     spark.task.disk_bytes_spilled:  0
|  |  |  |     spark.task.jvm_gc_time_ms:      3
|  |  |  |
|  |  |  `- ... (200 tasks)
|  |  |
|  |  `- spark.stage 13.0  "filter + project"                            0.3s
|  |
|  `- spark.job 8                                                        0.7s
|
|- spark.sql (Python auto-span)                                          0.1s
`- sql.query 43 (JVM)                                                    0.8s
   `- ...
```

For task modes, Spark plugins, diagnostics, and OSS Spark build instructions, see [docs/guide.md](docs/guide.md).

## Validation

Every public entry point validates endpoint and auth on setup and logs a warning if something is wrong. To fail fast instead:

```python
instrument(spark, destination="my_catalog.otel", validation="raise")
configure_log_export(spark, destination="my_catalog.otel", validation="raise")
```

## Performance

Benchmarks in this repo on TPC-DS 1000sf, 8x `i3.2xlarge`, DBR 17.3 LTS show **< 1% overhead** on classic and serverless for the default paths.

## Links

- [Python package docs](python/README.md) — logging, tracing, Model Serving, UDFs, SDP, Connect, profiling
- [Full guide](docs/guide.md) — JVM features, task modes, plugins, config reference, building from source
- [Configuration reference](docs/configuration.md) — every `spark.otel.*` key
- [Releases](https://github.com/christophergrant/spark-otel/releases) — source releases and pre-built artifacts when available

## License

Databricks License — see [LICENSE](LICENSE).
