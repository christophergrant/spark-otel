# Query Guide

How to find what you're looking for in your OTLP telemetry tables.

All queries use the v2 schema. Replace `catalog.schema.otel_logs` and `catalog.schema.otel_spans` with your actual table names.

---

## Databricks Surfaces

Use `databricks.surface` when you want to group by the Databricks execution
surface that emitted telemetry:

```sql
SELECT
  variant_get(resource.attributes, '$["databricks.surface"]', 'STRING') AS surface,
  service_name,
  count(*) AS rows
FROM catalog.schema.otel_spans
WHERE date >= current_date() - INTERVAL 1 DAY
GROUP BY surface, service_name
ORDER BY rows DESC
```

For Model Serving calls, client spans may have `surface = 'serverless'` while
the serving-side span has `surface = 'model_serving'`. Use endpoint attributes
such as `databricks.model_serving.endpoint.name` to identify the target endpoint.

---

## Logs

### What errors happened recently?

```sql
SELECT time, service_name, body::string AS message
FROM catalog.schema.otel_logs
WHERE severity_text IN ('ERROR', 'WARN')
  AND date >= current_date() - INTERVAL 1 DAY
ORDER BY time DESC
LIMIT 50
```

### What happened in my job?

Filter by `service_name` (set when you called `configure_log_export`) or by time window:

```sql
SELECT time, severity_text, body::string AS message
FROM catalog.schema.otel_logs
WHERE service_name = 'my-spark-job'
  AND date = current_date()
ORDER BY time
```

### What did a specific pipeline run log?

If you used `traced_spark` or `instrument`, your logs have `trace_id`. Find the trace ID from a span (see below), then pull all correlated logs:

```sql
SELECT time, severity_text, body::string AS message
FROM catalog.schema.otel_logs
WHERE trace_id = '<your-trace-id>'
ORDER BY time
```

### How many errors am I getting per day?

```sql
SELECT date, severity_text, COUNT(*) AS count
FROM catalog.schema.otel_logs
WHERE severity_text IN ('ERROR', 'WARN')
  AND date >= current_date() - INTERVAL 7 DAY
GROUP BY date, severity_text
ORDER BY date DESC, count DESC
```

### What code is producing errors?

```sql
SELECT
    variant_get(attributes, '$["code.function.name"]', 'STRING') AS function,
    variant_get(attributes, '$["code.file.path"]', 'STRING') AS file,
    COUNT(*) AS error_count
FROM catalog.schema.otel_logs
WHERE severity_text = 'ERROR'
  AND date >= current_date() - INTERVAL 1 DAY
GROUP BY 1, 2
ORDER BY error_count DESC
```

---

## Spans

### What ran recently?

```sql
SELECT time, name, service_name,
       (end_time_unix_nano - start_time_unix_nano) / 1e6 AS duration_ms,
       status.code AS status
FROM catalog.schema.otel_spans
WHERE date = current_date()
ORDER BY time DESC
LIMIT 20
```

### What's slow?

```sql
SELECT name, service_name, trace_id,
       (end_time_unix_nano - start_time_unix_nano) / 1e6 AS duration_ms
FROM catalog.schema.otel_spans
WHERE date = current_date()
  AND (end_time_unix_nano - start_time_unix_nano) / 1e6 > 5000
ORDER BY duration_ms DESC
LIMIT 20
```

### What failed?

```sql
SELECT time, name, service_name, trace_id,
       status.message AS error
FROM catalog.schema.otel_spans
WHERE status.code = 'STATUS_CODE_ERROR'
  AND date >= current_date() - INTERVAL 1 DAY
ORDER BY time DESC
```

### Show me everything in one trace

Use a `trace_id` from any of the queries above:

```sql
SELECT name, span_id, parent_span_id,
       (end_time_unix_nano - start_time_unix_nano) / 1e6 AS duration_ms,
       status.code AS status
FROM catalog.schema.otel_spans
WHERE trace_id = '<your-trace-id>'
ORDER BY start_time_unix_nano
```

### What Spark jobs ran and how long did they take?

```sql
SELECT name, trace_id,
       variant_get(attributes, '$["spark.job.id"]', 'STRING') AS job_id,
       (end_time_unix_nano - start_time_unix_nano) / 1e6 AS duration_ms
FROM catalog.schema.otel_spans
WHERE name LIKE 'spark.job%'
  AND date = current_date()
ORDER BY time DESC
LIMIT 20
```

### What SQL queries ran?

```sql
SELECT name, trace_id,
       variant_get(attributes, '$["db.query.text"]', 'STRING') AS query_text,
       (end_time_unix_nano - start_time_unix_nano) / 1e6 AS duration_ms
FROM catalog.schema.otel_spans
WHERE name LIKE 'spark.sql%'
  AND date = current_date()
ORDER BY duration_ms DESC
LIMIT 20
```

---

## Connecting Logs and Spans

### Find the logs for a failed span

```sql
-- Step 1: Find a failed span
SELECT trace_id, name, status.message AS error
FROM catalog.schema.otel_spans
WHERE status.code = 'STATUS_CODE_ERROR'
  AND date = current_date()
ORDER BY time DESC
LIMIT 1;

-- Step 2: Pull all logs for that trace
SELECT time, severity_text, body::string AS message
FROM catalog.schema.otel_logs
WHERE trace_id = '<trace-id-from-step-1>'
ORDER BY time;
```

### Join spans and logs in one query

```sql
SELECT s.name AS operation,
       s.trace_id,
       (s.end_time_unix_nano - s.start_time_unix_nano) / 1e6 AS duration_ms,
       l.severity_text,
       l.body::string AS log_message,
       l.time AS log_time
FROM catalog.schema.otel_spans s
JOIN catalog.schema.otel_logs l
  ON s.trace_id = l.trace_id
WHERE s.date = current_date()
  AND l.date = current_date()
  AND l.severity_text IN ('ERROR', 'WARN')
ORDER BY l.time
LIMIT 50
```

---

## SDP Pipelines

### Pipeline update history

```sql
SELECT name, trace_id,
       variant_get(attributes, '$["sdp.pipeline.name"]', 'STRING') AS pipeline,
       variant_get(attributes, '$["sdp.update.id"]', 'STRING') AS update_id,
       status.code AS status,
       (end_time_unix_nano - start_time_unix_nano) / 1e6 AS duration_ms
FROM catalog.schema.otel_spans
WHERE name = 'sdp.pipeline.update'
ORDER BY time DESC
LIMIT 20
```

### Flow-level detail for a pipeline update

```sql
SELECT name,
       variant_get(attributes, '$["sdp.flow.name"]', 'STRING') AS flow,
       variant_get(attributes, '$["sdp.flow.output_rows"]', 'INT') AS rows,
       variant_get(attributes, '$["sdp.flow.status"]', 'STRING') AS status,
       variant_get(attributes, '$["sdp.data_quality.dropped"]', 'INT') AS dq_dropped,
       (end_time_unix_nano - start_time_unix_nano) / 1e6 AS duration_ms
FROM catalog.schema.otel_spans
WHERE trace_id = '<update-trace-id>'
  AND name LIKE 'sdp.flow.%'
ORDER BY start_time_unix_nano
```

### Data quality failures

```sql
SELECT name, trace_id,
       evt.name AS event_name,
       variant_get(evt.attributes, '$["sdp.expectation.name"]', 'STRING') AS expectation,
       variant_get(evt.attributes, '$["sdp.expectation.failed_records"]', 'INT') AS failed_records
FROM catalog.schema.otel_spans
LATERAL VIEW explode(events) AS evt
WHERE name LIKE 'sdp.flow.%'
  AND evt.name = 'sdp.data_quality.expectation'
  AND variant_get(evt.attributes, '$["sdp.expectation.failed_records"]', 'INT') > 0
ORDER BY time DESC
```

---

## Who Ran This?

### Resource attributes (workspace, cluster, job)

```sql
SELECT DISTINCT
       service_name,
       variant_get(resource.attributes, '$["databricks.workspace.id"]', 'STRING') AS workspace,
       variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING') AS cluster,
       variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING') AS job_id
FROM catalog.schema.otel_spans
WHERE date = current_date()
```

## Tips

- **Always filter on `date`** — tables are liquid-clustered on `(time, service_name)`. Date filters are fast.
- **Use `service_name`** to narrow down to your job/pipeline.
- **Use `trace_id`** to see everything that happened in one operation — spans and logs together.
- **`body::string`** casts VARIANT log bodies to readable text.
- **`variant_get(col, '$["flat.key"]', 'TYPE')`** extracts flat OTEL attribute keys from VARIANT columns. Use bracket syntax for keys containing dots like `databricks.cluster.id`.
