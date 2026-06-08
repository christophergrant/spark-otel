# Troubleshooting

Use this when setup succeeds but telemetry does not show up where you expect.

## First Checks

Start with a side-effect-free config preview:

```python
from pyspark_otel import explain_config

plan = explain_config(spark, destination="main.otel", signals="traces,logs,metrics")
print(plan.as_dict())
print(plan.config_resolution["sources"])
```

Check these fields first:

| Field | What to look for |
| --- | --- |
| `endpoint` | Non-empty for OTLP export. Databricks runtimes should usually auto-detect it. |
| `config_resolution.sources` | Which source won for endpoint, tables, service name, auth, and transport. |
| `tables` | Fully-qualified UC tables when writing to Databricks tables. |
| `signals` | Includes the signal you expect to see. |
| `exporter` | `otlp`, `console`, or `otlp+console`. |
| `runtime_surface` | Confirms whether the package saw Spark Connect, Serverless, or Classic. |
| `backend_otel_detected` | `True` means a Classic JVM listener/plugin already owns backend Spark telemetry. |

Then run a live validation probe during setup:

```python
from pyspark_otel import instrument

otel = instrument(spark, destination="main.otel", validation="warn")
```

Use `validation="raise"` in CI, release gates, or fail-fast jobs.

## Console Sanity Check

If you need to separate instrumentation from backend routing, use stdout export:

```python
from pyspark_otel import instrument

instrument(spark, console=True, signals=("traces",))
spark.sql("SELECT 1 AS value").collect()
```

If stdout JSONL appears, Python instrumentation is installed and Spark actions are being wrapped. If stdout works but UC or your collector is empty, debug endpoint, auth, table routing, or network path.

## No Rows In UC Tables

Check the resolved table names:

```python
plan = explain_config(spark, destination="main.otel")
print(plan.tables)
```

Then query the same tables:

```sql
SELECT time, service_name, name, trace_id, status.code
FROM main.otel.otel_spans
ORDER BY time DESC
LIMIT 20;
```

Common causes:

| Symptom | Likely Cause | Fix |
| --- | --- | --- |
| `tables` is empty | No `destination=` or signal-specific table was configured. | Pass `destination="catalog.schema"` or explicit `*_table=` values. |
| Validation says no endpoint | Not on Databricks and no OTLP endpoint/profile was configured. | Pass `endpoint=`, set `OTEL_EXPORTER_OTLP_ENDPOINT`, or use a Databricks SDK profile. |
| HTTP 401/403 | Auth rejected. | Use native Databricks auth in-runtime, or configure OAuth/bearer/basic/custom headers. |
| Rows land for spans but not logs/metrics | Signal was not enabled or Classic JVM ownership reduced Python signals. | Check `plan.signals` and `plan.backend_otel_detected`. |
| Tables exist but inserts fail | Missing UC privileges. | Grant `USE CATALOG`, `USE SCHEMA`, and table create/modify privileges on the destination schema. |

## Serverless Startup Wheel Did Not Load

The enforced Serverless path needs both wheels in the base environment:

- `pyspark-otel`
- `databricks-serverless-otel-startup`

Confirm the kill switch is not set:

```python
import os

print(os.getenv("PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED"))
```

Run the smoke notebook/script:

```text
examples/serverless_autostart/serverless_startup_smoke.py
```

If startup loaded but no export destination was baked into the environment, configure routing with one of:

- `spark.otel.databricks.destination`
- `PYSPARK_OTEL_DATABRICKS_DESTINATION`
- a `databricks_serverless_otel_startup_config` module
- an explicit user call to `instrument(...)`

## Classic Cluster Has Duplicate Or Missing Spark Spans

On Classic, a JVM listener/plugin may already own Spark backend telemetry. In that case Python instrumentation defaults to propagation-only for Spark spans to avoid duplicates.

Check:

```python
from pyspark_otel import explain_config

plan = explain_config(spark, destination="main.otel")
print(plan.backend_otel_detected)
print(plan.create_spans)
```

If you intentionally want Python-side Spark action spans anyway, pass:

```python
instrument(spark, destination="main.otel", create_spans=True)
```

Use this carefully because it can duplicate Spark operation telemetry.

## Generic OTLP Collector Issues

For HTTP/protobuf:

```python
instrument(spark, endpoint="https://otel-collector.example.com:4318")
```

For gRPC:

```python
instrument(spark, endpoint="grpc://otel-collector.example.com:4317")
```

The gRPC exporter requires the `grpc` extra or equivalent dependency:

```bash
pip install "pyspark-otel[grpc]"
```

Signal-specific endpoint, protocol, headers, compression, timeout, and TLS settings follow standard `OTEL_EXPORTER_OTLP_*` environment variables where supported. See [Generic OTel Interop](otel-interop.md).

## Logging Debug Output

Enable package debug logs without changing application log export:

```bash
export PYSPARK_OTEL_LOG_LEVEL=DEBUG
```

Or in Spark:

```python
spark.conf.set("spark.otel.python.log.level", "DEBUG")
```

Use this for setup troubleshooting, then turn it back down for normal workloads.
