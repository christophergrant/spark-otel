-- =============================================================================
-- pyspark-otel Query Cookbook
-- Target: v2 schema tables (VARIANT attributes, liquid clustering)
-- Tables: my_catalog.otel.otel_spans, my_catalog.otel.otel_logs, my_catalog.otel.otel_metrics
-- =============================================================================
--
-- Helper shorthand used throughout:
--   va(col, key, type) = variant_get(col, '$["key"]', 'type')
--   ra(alias, key)     = variant_get(alias.resource.attributes, '$["key"]', 'STRING')
--
-- Swap table names to match your catalog.schema.table.
-- All queries use `date >= current_date() - INTERVAL N DAY` for partition pruning.
--
-- Attribute key reference (verified against emitted data):
--   spark.sql spans:        db.query.text
--   sql.query spans:        spark.sql.description, spark.sql.execution.id, spark.sql.job_group_id,
--                           spark.sql.physical_plan, spark.sql.reads_delta_log
--   spark.job spans:        spark.job.id
--   spark.stage spans:      spark.stage.id, spark.stage.attempt.id, spark.stage.name,
--                           spark.stage.num_tasks, spark.stage.operators,
--                           spark.sql.metric.internal_metrics_jvmgctime,
--                           spark.sql.metric.internal_metrics_executorruntime,
--                           spark.sql.metric.internal_metrics_shuffle_write_byteswritten,
--                           spark.sql.metric.internal_metrics_shuffle_read_localbytesread,
--                           spark.sql.metric.internal_metrics_output_byteswritten,
--                           spark.sql.metric.internal_metrics_input_bytesread
--   task logs:              spark.task.id, spark.task.duration_ms, spark.task.disk_bytes_spilled,
--                           spark.task.memory_bytes_spilled, spark.task.shuffle.read.bytes,
--                           spark.task.shuffle.write.bytes, spark.task.jvm_gc_time_ms,
--                           spark.task.failed, spark.task.failure_reason, spark.task.host,
--                           spark.executor.id, spark.stage.id, spark.stage.attempt.id
--   resource attrs:         databricks.job.id, databricks.cluster.id, databricks.cluster.name,
--                           databricks.workspace.id, databricks.compute.type,
--                           cloud.provider, cloud.region
--   NOTE: databricks.job.run.id is always NULL in current data — use databricks.job.id instead


-- =============================================================================
-- 0. SANITY CHECKS — is data flowing?
-- =============================================================================

-- 0a. Row counts per signal over the last 7 days
SELECT 'spans' AS signal, COUNT(*) AS rows FROM my_catalog.otel.otel_spans WHERE date >= current_date() - INTERVAL 7 DAY
UNION ALL
SELECT 'logs',           COUNT(*)         FROM my_catalog.otel.otel_logs    WHERE date >= current_date() - INTERVAL 7 DAY
UNION ALL
SELECT 'metrics',        COUNT(*)         FROM my_catalog.otel.otel_metrics WHERE date >= current_date() - INTERVAL 7 DAY;


-- 0b. Distinct services and span types (collapse numeric suffixes for readability)
SELECT service_name,
       split(name, ' ')[0] AS span_type,
       COUNT(*)             AS span_count
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
GROUP BY service_name, span_type
ORDER BY span_count DESC;


-- 0c. What resource attributes are present? (discover Databricks context)
--     NOTE: databricks.job.run.id is always NULL; use databricks.job.id for run correlation
SELECT variant_get(resource.attributes, '$["databricks.workspace.id"]', 'STRING')  AS workspace_id,
       variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING')    AS cluster_id,
       variant_get(resource.attributes, '$["databricks.cluster.name"]', 'STRING')  AS cluster_name,
       variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING')        AS job_id,
       variant_get(resource.attributes, '$["databricks.compute.type"]', 'STRING')  AS compute_type,
       variant_get(resource.attributes, '$["cloud.provider"]', 'STRING')           AS cloud,
       variant_get(resource.attributes, '$["cloud.region"]', 'STRING')             AS region,
       COUNT(*) AS spans
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
GROUP BY ALL
ORDER BY spans DESC
LIMIT 20;


-- =============================================================================
-- 1. TRACES — Job & query performance
-- =============================================================================

-- 1a. Slowest SQL queries in the last 7 days
--     spark.sql spans carry db.query.text; for detailed plan info, look at child sql.query spans
SELECT time,
       trace_id,
       variant_get(attributes, '$["db.query.text"]', 'STRING')   AS query_text,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1) AS duration_ms,
       status.code                                                  AS status_code,
       status.message                                               AS status_message
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name = 'spark.sql'
ORDER BY duration_ms DESC
LIMIT 25;


-- 1b. Slowest stages (identifies bottleneck stages across all jobs)
--     Stage-level metrics use spark.sql.metric.internal_metrics_* keys (SQL accumulator names)
SELECT time,
       trace_id,
       variant_get(attributes, '$["spark.stage.id"]', 'STRING')         AS stage_id,
       variant_get(attributes, '$["spark.stage.attempt.id"]', 'STRING') AS attempt,
       variant_get(attributes, '$["spark.stage.name"]', 'STRING')       AS stage_name,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1)     AS duration_ms,
       CAST(variant_get(attributes, '$["spark.stage.num_tasks"]', 'INT') AS INT) AS num_tasks,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_shuffle_read_localbytesread"]', 'BIGINT') AS BIGINT) AS shuffle_read,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_shuffle_write_byteswritten"]', 'BIGINT') AS BIGINT)  AS shuffle_write,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_jvmgctime"]', 'BIGINT') AS BIGINT)                  AS gc_time,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_executorruntime"]', 'BIGINT') AS BIGINT)             AS exec_runtime,
       status.code AS status_code
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name LIKE 'spark.stage%'
ORDER BY duration_ms DESC
LIMIT 25;


-- 1c. Failed jobs with error details
--     spark.job spans only carry spark.job.id (no result attribute)
SELECT time,
       trace_id,
       variant_get(attributes, '$["spark.job.id"]', 'STRING') AS job_id,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1) AS duration_ms,
       status.message AS error_message,
       variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING')      AS dbx_job_id,
       variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING')  AS cluster_id
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name LIKE 'spark.job%'
  AND status.code = 'STATUS_CODE_ERROR'
ORDER BY time DESC
LIMIT 25;


-- 1d. Full trace tree for a specific trace (replace TRACE_ID)
SELECT name,
       span_id,
       parent_span_id,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1) AS duration_ms,
       status.code AS status_code,
       time
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND trace_id = '<TRACE_ID>'
ORDER BY start_time_unix_nano;


-- 1e. Job-to-stage drill-down for a specific Databricks job
--     Uses databricks.job.id (not run.id, which is always NULL)
WITH job_spans AS (
  SELECT *
  FROM my_catalog.otel.otel_spans
  WHERE date >= current_date() - INTERVAL 7 DAY
    AND variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING') = '<JOB_ID>'
)
SELECT name,
       variant_get(attributes, '$["spark.job.id"]', 'STRING')   AS job_id,
       variant_get(attributes, '$["spark.stage.id"]', 'STRING') AS stage_id,
       variant_get(attributes, '$["spark.stage.name"]', 'STRING') AS stage_name,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1) AS duration_ms,
       CAST(variant_get(attributes, '$["spark.stage.num_tasks"]', 'INT') AS INT) AS num_tasks,
       status.code AS status_code
FROM job_spans
WHERE name LIKE 'spark.job%' OR name LIKE 'spark.stage%'
ORDER BY start_time_unix_nano;


-- =============================================================================
-- 2. SPILL & SHUFFLE ANALYSIS
-- =============================================================================

-- 2a. Stages with the most disk spill (aggregated from task completion logs)
--     Stage spans do NOT carry spill data — use task logs instead
SELECT variant_get(l.attributes, '$["spark.stage.id"]', 'STRING')   AS stage_id,
       variant_get(l.resource.attributes, '$["databricks.job.id"]', 'STRING')     AS dbx_job_id,
       variant_get(l.resource.attributes, '$["databricks.cluster.id"]', 'STRING') AS cluster_id,
       COUNT(*)                                                                    AS task_count,
       SUM(CAST(variant_get(l.attributes, '$["spark.task.disk_bytes_spilled"]', 'BIGINT') AS BIGINT))   AS total_disk_spill,
       SUM(CAST(variant_get(l.attributes, '$["spark.task.memory_bytes_spilled"]', 'BIGINT') AS BIGINT)) AS total_mem_spill,
       MAX(CAST(variant_get(l.attributes, '$["spark.task.disk_bytes_spilled"]', 'BIGINT') AS BIGINT))   AS max_task_disk_spill,
       ROUND(AVG(CAST(variant_get(l.attributes, '$["spark.task.duration_ms"]', 'BIGINT') AS BIGINT)), 1) AS avg_task_ms,
       MAX(CAST(variant_get(l.attributes, '$["spark.task.duration_ms"]', 'BIGINT') AS BIGINT))           AS max_task_ms
FROM my_catalog.otel.otel_logs l
WHERE l.date >= current_date() - INTERVAL 7 DAY
  AND variant_get(l.attributes, '$["spark.task.id"]', 'STRING') IS NOT NULL
  AND COALESCE(CAST(variant_get(l.attributes, '$["spark.task.disk_bytes_spilled"]', 'BIGINT') AS BIGINT), 0) > 0
GROUP BY ALL
ORDER BY total_disk_spill DESC
LIMIT 25;


-- 2b. Shuffle-heavy stages (from stage span accumulator metrics)
SELECT variant_get(attributes, '$["spark.stage.id"]', 'STRING')   AS stage_id,
       variant_get(attributes, '$["spark.stage.name"]', 'STRING') AS stage_name,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1) AS duration_ms,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_shuffle_read_localbytesread"]', 'BIGINT') AS BIGINT) AS shuffle_read,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_shuffle_write_byteswritten"]', 'BIGINT') AS BIGINT)  AS shuffle_write,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_input_bytesread"]', 'BIGINT') AS BIGINT)             AS input_bytes,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_output_byteswritten"]', 'BIGINT') AS BIGINT)         AS output_bytes
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name LIKE 'spark.stage%'
ORDER BY (COALESCE(CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_shuffle_read_localbytesread"]', 'BIGINT') AS BIGINT), 0)
        + COALESCE(CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_shuffle_write_byteswritten"]', 'BIGINT') AS BIGINT), 0)) DESC
LIMIT 25;


-- 2c. Task-level spill from logs (per-task granularity)
SELECT time,
       variant_get(attributes, '$["spark.stage.id"]', 'STRING')    AS stage_id,
       variant_get(attributes, '$["spark.task.id"]', 'STRING')     AS task_id,
       variant_get(attributes, '$["spark.executor.id"]', 'STRING') AS executor_id,
       variant_get(attributes, '$["spark.task.host"]', 'STRING')   AS host,
       CAST(variant_get(attributes, '$["spark.task.duration_ms"]', 'BIGINT') AS BIGINT)           AS duration_ms,
       CAST(variant_get(attributes, '$["spark.task.disk_bytes_spilled"]', 'BIGINT') AS BIGINT)    AS disk_spill,
       CAST(variant_get(attributes, '$["spark.task.memory_bytes_spilled"]', 'BIGINT') AS BIGINT)  AS mem_spill
FROM my_catalog.otel.otel_logs
WHERE date >= current_date() - INTERVAL 7 DAY
  AND variant_get(attributes, '$["spark.task.id"]', 'STRING') IS NOT NULL
  AND (COALESCE(CAST(variant_get(attributes, '$["spark.task.disk_bytes_spilled"]', 'BIGINT') AS BIGINT), 0) > 0
    OR COALESCE(CAST(variant_get(attributes, '$["spark.task.memory_bytes_spilled"]', 'BIGINT') AS BIGINT), 0) > 0)
ORDER BY disk_spill DESC
LIMIT 50;


-- =============================================================================
-- 3. TASK SKEW DETECTION
-- =============================================================================

-- 3a. Stages with task duration skew (max task >> median task = data skew)
WITH task_durations AS (
  SELECT variant_get(attributes, '$["spark.stage.id"]', 'STRING')          AS stage_id,
         variant_get(attributes, '$["spark.stage.attempt.id"]', 'STRING')  AS attempt_id,
         CAST(variant_get(attributes, '$["spark.task.duration_ms"]', 'BIGINT') AS BIGINT) AS duration_ms,
         variant_get(attributes, '$["spark.task.failed"]', 'STRING')       AS failed
  FROM my_catalog.otel.otel_logs
  WHERE date >= current_date() - INTERVAL 7 DAY
    AND variant_get(attributes, '$["spark.task.id"]', 'STRING') IS NOT NULL
)
SELECT stage_id,
       attempt_id,
       COUNT(*)                     AS task_count,
       ROUND(AVG(duration_ms), 1)   AS avg_ms,
       PERCENTILE(duration_ms, 0.5) AS p50_ms,
       PERCENTILE(duration_ms, 0.9) AS p90_ms,
       PERCENTILE(duration_ms, 0.99) AS p99_ms,
       MAX(duration_ms)              AS max_ms,
       ROUND(MAX(duration_ms) / NULLIF(PERCENTILE(duration_ms, 0.5), 0), 1) AS skew_ratio,
       SUM(CASE WHEN failed = 'true' THEN 1 ELSE 0 END) AS failed_tasks
FROM task_durations
GROUP BY stage_id, attempt_id
HAVING COUNT(*) >= 10  -- only stages with meaningful parallelism
ORDER BY skew_ratio DESC
LIMIT 25;


-- =============================================================================
-- 4. GC PRESSURE
-- =============================================================================

-- 4a. Stages where GC time is a significant fraction of executor runtime
--     Uses spark.sql.metric accumulator keys on stage spans
SELECT variant_get(attributes, '$["spark.stage.id"]', 'STRING')   AS stage_id,
       variant_get(attributes, '$["spark.stage.name"]', 'STRING') AS stage_name,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1) AS duration_ms,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_jvmgctime"]', 'BIGINT') AS BIGINT)      AS gc_time_ms,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_executorruntime"]', 'BIGINT') AS BIGINT) AS exec_run_ms,
       ROUND(
         CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_jvmgctime"]', 'BIGINT') AS DOUBLE)
         / NULLIF(CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_executorruntime"]', 'BIGINT') AS DOUBLE), 0)
         * 100, 1
       ) AS gc_pct
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name LIKE 'spark.stage%'
  AND COALESCE(CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_jvmgctime"]', 'BIGINT') AS BIGINT), 0) > 0
ORDER BY gc_pct DESC
LIMIT 25;


-- 4b. Task-level GC pressure from logs (per-task granularity)
SELECT variant_get(attributes, '$["spark.stage.id"]', 'STRING') AS stage_id,
       variant_get(attributes, '$["spark.task.id"]', 'STRING')  AS task_id,
       variant_get(attributes, '$["spark.task.host"]', 'STRING') AS host,
       CAST(variant_get(attributes, '$["spark.task.duration_ms"]', 'BIGINT') AS BIGINT)  AS duration_ms,
       CAST(variant_get(attributes, '$["spark.task.jvm_gc_time_ms"]', 'BIGINT') AS BIGINT) AS gc_time_ms,
       ROUND(
         CAST(variant_get(attributes, '$["spark.task.jvm_gc_time_ms"]', 'BIGINT') AS DOUBLE)
         / NULLIF(CAST(variant_get(attributes, '$["spark.task.duration_ms"]', 'BIGINT') AS DOUBLE), 0)
         * 100, 1
       ) AS gc_pct
FROM my_catalog.otel.otel_logs
WHERE date >= current_date() - INTERVAL 7 DAY
  AND variant_get(attributes, '$["spark.task.id"]', 'STRING') IS NOT NULL
  AND COALESCE(CAST(variant_get(attributes, '$["spark.task.jvm_gc_time_ms"]', 'BIGINT') AS BIGINT), 0) > 0
ORDER BY gc_pct DESC
LIMIT 25;


-- =============================================================================
-- 5. LOGS — Errors, failures, task completions
-- =============================================================================

-- 5a. Recent errors and warnings
SELECT time,
       severity_text,
       body::string AS message,
       trace_id,
       span_id,
       variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING')      AS dbx_job_id,
       variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING')  AS cluster_id
FROM my_catalog.otel.otel_logs
WHERE date >= current_date() - INTERVAL 1 DAY
  AND severity_text IN ('WARN', 'ERROR', 'FATAL')
ORDER BY time DESC
LIMIT 50;


-- 5b. Failed tasks with failure reasons
SELECT time,
       body::string AS message,
       variant_get(attributes, '$["spark.stage.id"]', 'STRING')             AS stage_id,
       variant_get(attributes, '$["spark.task.id"]', 'STRING')              AS task_id,
       variant_get(attributes, '$["spark.executor.id"]', 'STRING')          AS executor_id,
       variant_get(attributes, '$["spark.task.failure_reason"]', 'STRING')  AS failure_reason,
       variant_get(attributes, '$["spark.task.host"]', 'STRING')            AS host
FROM my_catalog.otel.otel_logs
WHERE date >= current_date() - INTERVAL 7 DAY
  AND variant_get(attributes, '$["spark.task.failed"]', 'STRING') = 'true'
ORDER BY time DESC
LIMIT 50;


-- 5c. Lifecycle events timeline for a Databricks job
--     Uses databricks.job.id (not run.id, which is always NULL)
SELECT time,
       severity_text,
       body::string AS message,
       trace_id,
       span_id
FROM my_catalog.otel.otel_logs
WHERE date >= current_date() - INTERVAL 7 DAY
  AND variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING') = '<JOB_ID>'
  AND variant_get(attributes, '$["spark.task.id"]', 'STRING') IS NULL  -- exclude task logs, keep lifecycle
ORDER BY time;


-- =============================================================================
-- 6. METRICS — Host, streaming, stage-level aggregations
-- =============================================================================

-- 6a. What metrics are being collected?
SELECT name,
       metric_type,
       description,
       COUNT(*) AS data_points
FROM my_catalog.otel.otel_metrics
WHERE date >= current_date() - INTERVAL 7 DAY
GROUP BY name, metric_type, description
ORDER BY data_points DESC;


-- 6b. Host CPU utilization over time (requires spark.otel.host.enabled=true)
SELECT time,
       gauge.value AS cpu_utilization_pct,
       variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING') AS cluster_id
FROM my_catalog.otel.otel_metrics
WHERE date >= current_date() - INTERVAL 1 DAY
  AND name = 'system.cpu.utilization'
ORDER BY time;


-- 6c. Streaming throughput over time
--     Gauge attributes use spark.streaming.query.name (not query.name)
SELECT time,
       name,
       gauge.value AS value,
       variant_get(gauge.attributes, '$["spark.streaming.query.name"]', 'STRING') AS query_name,
       variant_get(gauge.attributes, '$["spark.streaming.query.id"]', 'STRING')   AS query_id
FROM my_catalog.otel.otel_metrics
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name IN ('spark.streaming.input_rows_per_second', 'spark.streaming.processed_rows_per_second')
ORDER BY time;


-- 6d. Stage-level shuffle and spill metrics (from metric signal, not spans)
--     Actual metric names use spark.stage.shuffle.write.bytes, etc.
SELECT time,
       name,
       sum.value AS value,
       variant_get(sum.attributes, '$["spark.stage.id"]', 'STRING')   AS stage_id,
       variant_get(sum.attributes, '$["spark.stage.name"]', 'STRING') AS stage_name
FROM my_catalog.otel.otel_metrics
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name IN ('spark.stage.shuffle.write.bytes', 'spark.stage.shuffle.read.bytes',
               'spark.stage.disk.spill.bytes', 'spark.stage.memory.spill.bytes')
  AND COALESCE(sum.value, 0) > 0
ORDER BY sum.value DESC
LIMIT 25;


-- 6e. Memory usage (host-level, requires host metrics enabled)
SELECT time,
       name,
       gauge.value AS bytes,
       variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING') AS cluster_id
FROM my_catalog.otel.otel_metrics
WHERE date >= current_date() - INTERVAL 1 DAY
  AND name IN ('system.memory.total', 'system.memory.available', 'system.memory.free')
ORDER BY time;


-- =============================================================================
-- 7. CROSS-SIGNAL CORRELATION
-- =============================================================================

-- 7a. For a slow SQL query, find its stages + any correlated error logs
--     (auto-picks the slowest spark.sql span)
WITH slow_trace AS (
  SELECT trace_id FROM my_catalog.otel.otel_spans
  WHERE date >= current_date() - INTERVAL 7 DAY
    AND name = 'spark.sql'
  ORDER BY (end_time_unix_nano - start_time_unix_nano) DESC
  LIMIT 1
)
SELECT 'span' AS signal,
       s.name,
       ROUND((s.end_time_unix_nano - s.start_time_unix_nano) / 1e6, 1) AS duration_ms,
       s.status.code AS status,
       NULL AS severity,
       s.time
FROM my_catalog.otel.otel_spans s
JOIN slow_trace t ON s.trace_id = t.trace_id
WHERE s.date >= current_date() - INTERVAL 7 DAY

UNION ALL

SELECT 'log',
       l.body::string,
       NULL,
       NULL,
       l.severity_text,
       l.time
FROM my_catalog.otel.otel_logs l
JOIN slow_trace t ON l.trace_id = t.trace_id
WHERE l.date >= current_date() - INTERVAL 7 DAY
  AND l.severity_text IN ('WARN', 'ERROR', 'FATAL')

ORDER BY time;


-- 7b. Job-level summary: spans + errors + task stats in one view
--     Uses databricks.job.id (not run.id) for filtering
WITH job_filter AS (
  SELECT '<JOB_ID>' AS job_id
),
span_summary AS (
  SELECT COUNT(*) AS total_spans,
         SUM(CASE WHEN status.code = 'STATUS_CODE_ERROR' THEN 1 ELSE 0 END) AS error_spans,
         COUNT(DISTINCT trace_id) AS traces,
         MAX(ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1)) AS max_span_ms
  FROM my_catalog.otel.otel_spans, job_filter
  WHERE date >= current_date() - INTERVAL 7 DAY
    AND variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING') = job_filter.job_id
),
log_summary AS (
  SELECT COUNT(*) AS total_logs,
         SUM(CASE WHEN severity_text = 'ERROR' THEN 1 ELSE 0 END) AS error_logs,
         SUM(CASE WHEN variant_get(attributes, '$["spark.task.id"]', 'STRING') IS NOT NULL THEN 1 ELSE 0 END) AS task_logs,
         SUM(CASE WHEN variant_get(attributes, '$["spark.task.failed"]', 'STRING') = 'true' THEN 1 ELSE 0 END) AS failed_tasks
  FROM my_catalog.otel.otel_logs, job_filter
  WHERE date >= current_date() - INTERVAL 7 DAY
    AND variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING') = job_filter.job_id
)
SELECT * FROM span_summary CROSS JOIN log_summary;


-- =============================================================================
-- 8. REGRESSION DETECTION — Compare runs over time
-- =============================================================================

-- 8a. Job duration trend for a recurring Databricks job
--     Groups by cluster_id as a proxy for run isolation (run_id is always NULL)
SELECT date,
       variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING') AS cluster_id,
       MIN(time) AS started,
       MAX(ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1)) AS max_sql_duration_ms,
       COUNT(*) AS span_count,
       SUM(CASE WHEN status.code = 'STATUS_CODE_ERROR' THEN 1 ELSE 0 END) AS errors
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 30 DAY
  AND variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING') = '<JOB_ID>'
  AND name = 'spark.sql'
GROUP BY date, variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING')
ORDER BY date;


-- 8b. Stage duration comparison between two clusters/runs
SELECT variant_get(attributes, '$["spark.stage.id"]', 'STRING')                 AS stage_id,
       variant_get(attributes, '$["spark.stage.name"]', 'STRING')               AS stage_name,
       variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING') AS cluster_id,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1) AS duration_ms,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_shuffle_read_localbytesread"]', 'BIGINT') AS BIGINT) AS shuffle_read,
       CAST(variant_get(attributes, '$["spark.sql.metric.internal_metrics_shuffle_write_byteswritten"]', 'BIGINT') AS BIGINT)  AS shuffle_write
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name LIKE 'spark.stage%'
  AND variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING') IN ('<CLUSTER_A>', '<CLUSTER_B>')
ORDER BY stage_id, cluster_id;


-- =============================================================================
-- 9. STREAMING HEALTH
-- =============================================================================

-- 9a. Streaming query progress log timeline
--     NOTE: widen window if streaming data is intermittent
SELECT time,
       variant_get(attributes, '$["spark.streaming.query.name"]', 'STRING')            AS query_name,
       variant_get(attributes, '$["spark.streaming.batch_id"]', 'STRING')              AS batch_id,
       variant_get(attributes, '$["spark.streaming.batch_duration_ms"]', 'STRING')     AS batch_ms,
       variant_get(attributes, '$["spark.streaming.num_input_rows"]', 'STRING')        AS input_rows,
       variant_get(attributes, '$["spark.streaming.input_rows_per_second"]', 'STRING')     AS in_rows_sec,
       variant_get(attributes, '$["spark.streaming.processed_rows_per_second"]', 'STRING') AS proc_rows_sec
FROM my_catalog.otel.otel_logs
WHERE date >= current_date() - INTERVAL 7 DAY
  AND event_name = 'streaming.query.progress'
ORDER BY time;


-- =============================================================================
-- 10. SERVERLESS / CONNECT QUERIES
-- =============================================================================

-- 10a. Connect RPC spans — what executed on serverless?
SELECT time,
       trace_id,
       name                                                              AS rpc_method,
       variant_get(attributes, '$["spark.connect.operation_id"]', 'STRING')   AS operation_id,
       variant_get(attributes, '$["spark.connect.session_id"]', 'STRING')     AS session_id,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e6, 1)          AS duration_ms,
       CAST(variant_get(attributes, '$["spark.connect.total_rows"]', 'BIGINT') AS BIGINT) AS total_rows,
       CAST(variant_get(attributes, '$["spark.connect.response_count"]', 'BIGINT') AS BIGINT) AS response_batches,
       status.code AS status_code,
       status.message AS status_message
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name LIKE 'spark.connect.%'
ORDER BY duration_ms DESC
LIMIT 25;


-- 10b. Serverless vs Classic: execution volume comparison
SELECT variant_get(resource.attributes, '$["databricks.compute.type"]', 'STRING') AS compute_type,
       date,
       COUNT(*)                                                                     AS span_count,
       COUNT(DISTINCT trace_id)                                                     AS trace_count,
       ROUND(AVG((end_time_unix_nano - start_time_unix_nano) / 1e6), 1)            AS avg_duration_ms,
       SUM(CASE WHEN status.code = 'STATUS_CODE_ERROR' THEN 1 ELSE 0 END)          AS errors
FROM my_catalog.otel.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND (name LIKE 'spark.sql%' OR name LIKE 'spark.connect.%')
GROUP BY ALL
ORDER BY date, compute_type;


-- 10c. Connect plan metrics (extracted from span events)
--      Plan metrics are captured as span events with up to 200 metrics per RPC.
--      This query shows what metrics are available.
SELECT s.trace_id,
       variant_get(s.attributes, '$["spark.connect.operation_id"]', 'STRING') AS operation_id,
       e.name AS metric_event_name,
       e.attributes
FROM my_catalog.otel.otel_spans s
LATERAL VIEW EXPLODE(events) AS e
WHERE s.date >= current_date() - INTERVAL 7 DAY
  AND s.name LIKE 'spark.connect.%'
  AND e.name IS NOT NULL
LIMIT 50;


-- 10d. Serverless cost tracking (requires gold_serverless_usage to be populated)
--      Until gold table is built, approximate from system tables directly:
SELECT DATE_TRUNC('HOUR', usage_start_time) AS hour,
       SUM(usage_quantity)                  AS dbus,
       FIRST(sku_name)                      AS sku
FROM system.billing.usage
WHERE usage_date >= current_date() - INTERVAL 7 DAY
  AND sku_name LIKE '%SERVERLESS%'
GROUP BY 1
ORDER BY 1;


-- 9b. Streaming batch duration trend (for detecting degradation)
SELECT time,
       variant_get(attributes, '$["spark.streaming.query.name"]', 'STRING')        AS query_name,
       CAST(variant_get(attributes, '$["spark.streaming.batch_id"]', 'STRING') AS INT) AS batch_id,
       CAST(variant_get(attributes, '$["spark.streaming.batch_duration_ms"]', 'STRING') AS BIGINT) AS batch_ms,
       CAST(variant_get(attributes, '$["spark.streaming.num_input_rows"]', 'STRING') AS BIGINT)    AS input_rows,
       variant_get(attributes, '$["spark.streaming.query.id"]', 'STRING') AS query_id
FROM my_catalog.otel.otel_logs
WHERE date >= current_date() - INTERVAL 7 DAY
  AND event_name = 'streaming.query.progress'
ORDER BY time;
