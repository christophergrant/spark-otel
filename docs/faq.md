# FAQ

## Authentication

### How does auth work on Databricks?

On Databricks, auth is **automatic** — you don't need to configure anything.

The listener resolves credentials in this order:

1. **Explicit OAuth** — if you set `spark.otel.auth.client.id` + `spark.otel.auth.client.secret`, those are used directly (useful for service principals or cross-workspace export).
2. **Static bearer token** — if you set `spark.otel.auth.token`, it's sent as-is in every request.
3. **Databricks native auth** — the default. On classic clusters, the listener reads the notebook/job API token via DBUtils. On Connect/serverless, the Python SDK uses the session's existing credentials.

Native auth re-reads the token on every export batch, so it stays fresh even if the platform rotates it.

### How does auth work for OSS Spark?

You must configure auth explicitly. Two options:

- **OAuth service principal**: set `spark.otel.auth.client.id`, `spark.otel.auth.client.secret`, and optionally `spark.otel.auth.token.url` and `spark.otel.auth.scopes`.
- **Static token**: set `spark.otel.auth.token` to a bearer token.

If your OTLP collector doesn't require auth (e.g., a local Jaeger), no config is needed.

### Does auth work for long-running jobs?

Yes. Tokens are refreshed automatically before each export batch:

- **JVM**: the OTLP exporter calls a header supplier function on every export — tokens are fetched fresh, not cached at startup.
- **Python**: `_RefreshingExporter` calls `_AuthHeaderProvider.headers()` before each export. OAuth tokens are cached but refreshed 60 seconds before expiry.
- **Retry on refresh failure**: the Python SDK retries OAuth token acquisition up to 3 times with exponential backoff (1s, 2s). If refresh still fails, the previous token is reused as a fallback rather than dropping auth entirely.

A 24-hour streaming job or a multi-hour batch job will keep exporting without auth issues.

### What happens if auth fails mid-job?

Export batches that fail with 401/403 are **dropped silently** — no exception is thrown to your application code. The listener logs a rate-limited error message (at most once per minute per signal type) to the driver logs so you can diagnose the issue. Telemetry continues to buffer, and the next export attempt fetches a fresh token.

Your Spark job is never interrupted by a telemetry auth failure.

---

## Pricing and Cost

### How is telemetry ingestion priced?

The Databricks OTLP endpoint (`/api/2.0/otel`) is a **platform service**. Data is written to Unity Catalog Delta tables. The primary costs are:

- **Storage**: UC table storage for spans, logs, and metrics (standard Delta table pricing).
- **Query compute**: whatever warehouse or cluster you use to query the telemetry tables.
- **No separate ingestion cost**: the OTLP endpoint itself doesn't incur per-request charges.

### How much data does it produce?

It depends on your workload and configuration. Rough guidelines:

| Signal | Volume driver | Typical size |
|--------|--------------|-------------|
| **Spans** (traces) | One per SQL query, job, stage. Tasks depend on `task.mode`. | Small for most jobs; can grow with `task.mode=full` |
| **Logs** | One per task (default), plus application `logging` calls | Moderate; scales with task count |
| **Metrics** | Exported every 10s (configurable), small payload (~1KB) | Very small |

A typical batch job with default settings produces a few hundred to a few thousand rows across all three tables.

### How do I control cost?

The biggest volume lever is **task telemetry**. Key controls:

| Config | Default | Effect |
|--------|---------|--------|
| `spark.otel.task.mode` | `logs` | `logs` = 1 log per task (low). `hybrid` = outlier spans only. `full` = span per task (high). |
| `spark.otel.task.logs.sampling.rate` | `1.0` | Reduce to 0.1–0.5 for large jobs to cut log volume |
| `spark.otel.task.maxSpansPerStage` | `100` | Hard cap on spans per stage in hybrid/full mode |
| `spark.otel.traces.enabled` | `true` | Disable traces entirely if you only want logs/metrics |
| `spark.otel.metrics.enabled` | `true` | Disable metrics if not needed |
| `spark.otel.logs.enabled` | `true` | Disable logs if not needed |
| `spark.otel.host.enabled` | `false` | Host metrics (CPU/mem/disk) are opt-in |
| `spark.otel.diag.enabled` | `false` | Thread dumps and heap histograms are opt-in |

For most workloads the defaults (`task.mode=logs`, no host metrics, no diagnostics) produce modest volume. Only `task.mode=full` on a job with millions of tasks can produce significant cost.

---

## Compute Compatibility

### Which Databricks compute types are supported?

| Compute | Python SDK | JVM Listener | Notes |
|---------|-----------|-------------|-------|
| **Classic clusters** (All-Purpose / Job) | Yes | Yes | Full signal coverage |
| **Spark Connect** | Yes | No | Python-side tracing and logging |
| **Serverless** | Yes | No | Same as Connect |
| **SDP / DLT** | Yes | No | Pipeline-level instrumentation via `instrument_sdp()` |
| **Docker Container Services** | Yes | Yes | Best-effort validation via Databricks integration tests |

### What's the difference between the JVM listener and the Python SDK?

**JVM listener** — installs as a Spark listener on classic clusters. Captures the full execution hierarchy: SQL → Job → Stage → Task, including per-task shuffle, GC, spill metrics and physical query plans. Requires an init script and JAR.

**Python SDK** — install the GitHub release wheel and add a one-liner. Works on all compute types. Captures Python `logging` output, DataFrame action traces (`spark.sql()`, `collect()`, `save()`), UDF spans, and streaming batch telemetry. No JVM needed.

**Best practice on classic clusters**: use both. The JVM listener gives you deep Spark execution detail; the Python SDK gives you application-level context. They export to the same UC tables and traces are correlated automatically.

### Does it work on OSS (non-Databricks) Spark?

Yes. The Python SDK works with any PySpark 4.0+ session. The JVM listener can be built from source. You need to provide an explicit OTLP endpoint and auth config — there's no Databricks auto-detection.

```python
from pyspark_otel import instrument
from pyspark_otel.config import OtelConfig

cfg = OtelConfig.for_otel_endpoint(
    hostname="otel-collector.internal:4318",
    service_name="my-spark-job",
)
instrument(spark, config=cfg)
```

---

## Reliability

### Does telemetry affect my Spark job's performance?

The listener is designed for **< 1% overhead** (benchmarked on TPC-DS 1000sf, 8× i3.2xlarge, DBR 17.3 LTS). Key design decisions:

- Telemetry is processed on a **dedicated listener bus queue**, not the shared Spark event queue.
- Exports are **batched and async** — default flush every 5 seconds, with a bounded queue of 2048 items.
- If the export queue fills up, oldest events are **dropped** rather than blocking your job.

### Can telemetry crash or slow down my job?

No. All telemetry code runs in isolated try/catch blocks. Export failures are logged and swallowed — they never propagate exceptions to Spark. If the OTLP endpoint goes down entirely, events are silently dropped after the queue fills. Your Spark job continues unaffected.

### What happens at startup if the endpoint is misconfigured?

By default, JVM listener startup is best-effort: export failures are logged, telemetry may be dropped, and the Spark job continues. To make setup fail fast, set `spark.otel.connection.validate=true`. If validation fails:

- **401/403** (bad auth): startup fails with a clear error message so you can fix your config.
- **5xx** (transient server error): logs a warning but proceeds — the endpoint may recover.
- **Connection refused**: startup fails with an error pointing to the endpoint URL.

Leave `spark.otel.connection.validate=false` to skip validation and start exporting optimistically.

### What about Structured Streaming jobs that run for days?

Streaming jobs work well. Token refresh handles long-lived sessions (see auth section above). The batch processor flushes on a timer, so even low-throughput streaming jobs export promptly. The `instrument_streaming()` entry point adds per-batch spans with output rows, backlog bytes, and processing time.

---

## Setup

### What's the minimal setup on Databricks?

**For Python logging only** (works on any compute):

Build the Python wheel from `python/`, or download `pyspark_otel-<version>-py3-none-any.whl` from [GitHub Releases](https://github.com/christophergrant/spark-otel/releases) when assets are available. The wheel is not on PyPI yet.

```python
%pip install /path/to/pyspark_otel-<version>-py3-none-any.whl
```

```python
from pyspark_otel.log_export import configure_log_export

configure_log_export(spark, catalog="my_catalog", schema="otel")
```

That's it. Auth and endpoint are auto-detected. Logs land in `my_catalog.otel.otel_logs`.

**For full JVM instrumentation** (classic clusters only):

1. Upload the assembly JAR and init script to a UC Volume.
2. Add the init script to your cluster config.
3. Set Spark config:

```
spark.otel.databricks.destination    my_catalog.otel
```

That is enough for the standard v2 tables:
- `my_catalog.otel.otel_spans`
- `my_catalog.otel.otel_logs`
- `my_catalog.otel.otel_metrics`

### Do I need to create the UC tables manually?

No. The Databricks OTLP endpoint creates the tables automatically on first write, as long as your principal has `CREATE TABLE` permission on the target schema.

### Can I send telemetry to a non-Databricks backend?

Yes. Set `spark.otel.exporter.otlp.endpoint` to any OTLP-compatible collector (Jaeger, Grafana Tempo, Datadog, etc.). The listener speaks standard OTLP — it's not locked to Databricks.

---

## Data and Querying

### What tables are created?

Three tables, one per signal:

| Table | Contains |
|-------|---------|
| `otel_spans` | Traces — one row per span (SQL query, job, stage, task, Python action, etc.) |
| `otel_logs` | Log records — Python `logging` output, task completion logs, lifecycle events |
| `otel_metrics` | Metrics — gauges, sums, histograms exported on a timer |

### How do I query them?

Standard SQL against Delta tables. Attributes are stored as `VARIANT` columns. Use `variant_get()` to extract fields:

```sql
-- Find slow stages in the last hour
SELECT
    name,
    trace_id,
    CAST((end_time_unix_nano - start_time_unix_nano) / 1e6 AS INT) AS duration_ms
FROM my_catalog.otel.otel_spans
WHERE name LIKE 'Stage %'
  AND start_time_unix_nano > (UNIX_TIMESTAMP() - 3600) * 1000000000
ORDER BY duration_ms DESC
LIMIT 20;

-- Task-level detail from logs
SELECT
    variant_get(attributes, '$["spark.task.id"]', 'STRING') AS task_id,
    variant_get(attributes, '$["spark.task.duration_ms"]', 'INT') AS dur_ms,
    variant_get(attributes, '$["spark.task.shuffle.read.bytes"]', 'BIGINT') AS shuffle_read
FROM my_catalog.otel.otel_logs
WHERE trace_id = '<your-trace-id>'
ORDER BY dur_ms DESC;
```

### How long is telemetry retained?

Retention is up to you — it's your Delta table. Apply standard Delta `OPTIMIZE`, `VACUUM`, and table properties (`delta.deletedFileRetentionDuration`, etc.) as needed.
