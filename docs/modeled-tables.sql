-- =============================================================================
-- Gold Tables: Spark Observability
--
-- Bronze = raw OTLP tables (otel_spans, otel_logs, otel_metrics)
-- Gold   = OTLP fused with Databricks system tables
--
-- System table joins:
--   system.compute.clusters        → node types, worker count, autoscale, DBR
--   system.billing.usage           → DBUs consumed per cluster per hour
--   system.billing.list_prices     → $/DBU for cost estimation
--   system.lakeflow.jobs           → job name, creator, schedule, tags
--   system.lakeflow.job_run_timeline → trigger, queue/setup/exec durations, result
--   system.compute.node_timeline   → per-node CPU%, mem%, network, disk
--   system.query.history           → statement text, read/written bytes, cache hit
--
-- 4 gold tables + 1 live view. Zero joins at read time. Every row is self-contained.
--
-- Compute mode coverage:
--   gold_query_performance   → Classic + Serverless/Connect
--   gold_task_analysis       → Classic only (serverless has no task-level spans)
--   gold_cluster_efficiency  → Classic only (serverless has no node_timeline)
--   gold_serverless_usage    → Serverless/Connect only (billing + query.history)
--   gold_query_health_live   → Classic + Serverless (degrades gracefully)
-- =============================================================================


-- ─────────────────────────────────────────────────────────────────────────────
-- 1. gold_query_performance
--
-- One row per SQL execution. THE table for "what ran, was it healthy, what
-- did it cost, and where do I look?"
--
-- Supports BOTH Classic and Serverless/Connect compute:
--   Classic    → spark.sql spans with full job/stage/task child hierarchy
--   Serverless → spark.connect.* RPC spans (ExecutePlan, ReattachExecute, AnalyzePlan)
--
-- Fuses:
--   OTLP spans     → timing, status, shuffle/spill, stage breakdown (Classic)
--                  → RPC timing, operation_id, row counts (Serverless)
--   clusters       → what hardware was this running on (Classic only, NULL for serverless)
--   billing        → how many DBUs did this time window burn (both)
--   list_prices    → what did those DBUs actually cost (both)
--   jobs           → job name, schedule, owner (both)
--   job_run_timeline → trigger, queue wait, setup overhead (both)
--   query.history  → statement text, rows read/produced, cache hits (both)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE ${catalog}.${schema}.gold_query_performance (

  -- ── identity ──────────────────────────────────────────────────────────────
  trace_id                STRING        NOT NULL,
  span_id                 STRING        NOT NULL,
  sql_execution_id        STRING,
  date                    DATE          NOT NULL,

  -- ── compute mode ──────────────────────────────────────────────────────────
  compute_type            STRING        NOT NULL
    COMMENT 'classic | serverless | connect — determines which columns are populated',

  -- ── from OTLP spans ───────────────────────────────────────────────────────
  sql_description         STRING        COMMENT 'Truncated SQL text from span attributes',
  physical_plan           STRING,
  start_ts                TIMESTAMP     NOT NULL,
  end_ts                  TIMESTAMP,
  duration_ms             DOUBLE,
  status_code             STRING        COMMENT 'OK | ERROR | UNSET',
  status_message          STRING,
  is_error                BOOLEAN       GENERATED ALWAYS AS (status_code = 'STATUS_CODE_ERROR'),

  -- app context (from OTLP resource attributes)
  app_id                  STRING,
  app_name                STRING,
  service_name            STRING,
  otel_version            STRING,
  workspace_url           STRING,
  workspace_id            STRING,
  cluster_id              STRING,
  databricks_user         STRING,

  -- ── Connect/Serverless-specific (NULL for classic) ──────────────────────
  connect_operation_id    STRING        COMMENT 'spark.connect.operation_id — unique per ExecutePlan RPC',
  connect_session_id      STRING        COMMENT 'spark.connect.session_id',
  connect_server_session_id STRING      COMMENT 'spark.connect.server_session_id',
  connect_method          STRING        COMMENT 'ExecutePlan | ReattachExecute | AnalyzePlan',
  connect_response_count  BIGINT        COMMENT 'Number of Arrow batches streamed back',
  connect_total_rows      BIGINT        COMMENT 'Total rows across all response batches',
  connect_plan_metrics    ARRAY<STRUCT<
    name: STRING, value: BIGINT, metric_type: STRING
  >>                                    COMMENT 'Execution plan metrics captured as span events (up to 200)',

  -- pre-aggregated from child spans (Classic only — NULL for serverless)
  job_count               INT           COMMENT 'NULL for serverless (no child job spans)',
  stage_count             INT           COMMENT 'NULL for serverless (no child stage spans)',
  task_count              BIGINT        COMMENT 'NULL for serverless (no child task spans)',
  total_input_bytes       BIGINT,
  total_output_bytes      BIGINT,
  total_shuffle_read_bytes  BIGINT,
  total_shuffle_write_bytes BIGINT,
  total_spill_disk_bytes  BIGINT,
  total_spill_memory_bytes BIGINT,

  -- worst-offender (find the bottleneck instantly)
  max_stage_duration_ms   DOUBLE,
  max_stage_spill_bytes   BIGINT,
  slowest_stage_name      STRING,

  -- stage breakdown (EXPLODE when needed)
  stages                  ARRAY<STRUCT<
    stage_id: INT, attempt_id: INT, name: STRING,
    num_tasks: INT, duration_ms: DOUBLE, status_code: STRING,
    input_bytes: BIGINT, output_bytes: BIGINT,
    shuffle_read_bytes: BIGINT, shuffle_write_bytes: BIGINT,
    spill_disk_bytes: BIGINT, spill_memory_bytes: BIGINT
  >>,

  -- ── from system.compute.clusters (Classic only — NULL for serverless) ─────
  cluster_name            STRING,
  driver_node_type        STRING        COMMENT 'e.g. i3.xlarge — NULL for serverless',
  worker_node_type        STRING        COMMENT 'e.g. i3.xlarge — NULL for serverless',
  worker_count            BIGINT        COMMENT 'Fixed-size clusters — NULL for serverless',
  min_autoscale_workers   BIGINT,
  max_autoscale_workers   BIGINT,
  dbr_version             STRING        COMMENT 'e.g. 15.4.x-scala2.12',
  cluster_source          STRING        COMMENT 'UI | API | JOB | PIPELINE',
  data_security_mode      STRING,

  -- ── from system.billing.usage ─────────────────────────────────────────────
  dbus_consumed           DECIMAL(38,6) COMMENT 'DBUs apportioned to this query time window',
  sku_name                STRING        COMMENT 'e.g. ENTERPRISE_ALL_PURPOSE_COMPUTE',
  billing_origin_product  STRING,

  -- ── from system.billing.list_prices ───────────────────────────────────────
  price_per_dbu           DECIMAL(38,6) COMMENT 'USD per DBU at list price',
  estimated_cost_usd      DECIMAL(38,6) COMMENT 'dbus_consumed * price_per_dbu',

  -- ── from system.lakeflow.jobs ─────────────────────────────────────────────
  job_name                STRING        COMMENT 'User-defined job name',
  job_creator             STRING,
  job_trigger_type        STRING        COMMENT 'PERIODIC | CONTINUOUS | FILE_ARRIVAL | ONE_TIME',
  job_tags                MAP<STRING, STRING>,

  -- ── from system.lakeflow.job_run_timeline ─────────────────────────────────
  databricks_job_id       STRING,
  databricks_run_id       STRING,
  run_result_state        STRING        COMMENT 'SUCCESS | FAILED | TIMED_OUT | CANCELED',
  run_trigger_type        STRING,
  queue_duration_s        BIGINT        COMMENT 'Seconds waiting in queue',
  setup_duration_s        BIGINT        COMMENT 'Seconds in cluster setup',
  execution_duration_s    BIGINT        COMMENT 'Seconds in execution',
  cleanup_duration_s      BIGINT        COMMENT 'Seconds in cleanup',

  -- ── from system.query.history (when available) ────────────────────────────
  statement_id            STRING        COMMENT 'Correlation to query.history',
  query_read_rows         BIGINT,
  query_read_bytes        BIGINT,
  query_produced_rows     BIGINT,
  query_shuffle_read_bytes BIGINT       COMMENT 'Warehouse-level shuffle',
  query_spilled_local_bytes BIGINT      COMMENT 'Warehouse-level spill',
  query_from_cache        BOOLEAN       COMMENT 'Result served from cache?',
  query_total_task_duration_ms BIGINT   COMMENT 'Sum of all task durations across cores',

  -- ── deep links ────────────────────────────────────────────────────────────
  link_sql_spark_ui       STRING        COMMENT 'Spark UI → SQL detail (live cluster)',
  link_cluster_spark_ui   STRING        COMMENT 'Databricks → cluster Spark UI tab',
  link_job_run            STRING        COMMENT 'Databricks → job run page',
  link_query_history      STRING        COMMENT 'Databricks → query history detail'
)
USING delta
CLUSTER BY (date, compute_type, cluster_id, databricks_job_id)
COMMENT 'Gold: SQL execution performance — Classic (spark.sql hierarchy) + Serverless (Connect RPC) + billing + job context + query history'
TBLPROPERTIES ('delta.parquet.compression.codec' = 'zstd');


-- ─────────────────────────────────────────────────────────────────────────────
-- 2. gold_task_analysis
--
-- One row per task. For answering "why was it slow?" with full infra context.
--
-- ⚠️  CLASSIC COMPUTE ONLY — Serverless/Connect does not emit task-level spans.
-- On serverless, the Spark engine runs server-side with no JVM listener; only
-- RPC-level spans (spark.connect.*) are captured. For serverless query analysis,
-- use gold_query_performance with compute_type='serverless' and the Connect-
-- specific columns (connect_plan_metrics, connect_total_rows, etc.).
--
-- Fuses:
--   OTLP task spans     → per-task metrics, skew detection
--   clusters            → what node type this executor runs on
--   node_timeline       → was the node CPU/mem saturated when this task ran?
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE ${catalog}.${schema}.gold_task_analysis (

  -- ── identity ──────────────────────────────────────────────────────────────
  trace_id                STRING        NOT NULL,
  span_id                 STRING        NOT NULL,
  task_id                 BIGINT,
  date                    DATE          NOT NULL,

  -- ── from OTLP spans ───────────────────────────────────────────────────────
  executor_id             STRING,
  host                    STRING,
  start_ts                TIMESTAMP,
  end_ts                  TIMESTAMP,
  duration_ms             DOUBLE,
  jvm_gc_time_ms          BIGINT,
  input_bytes             BIGINT,
  output_bytes            BIGINT,
  shuffle_read_bytes      BIGINT,
  shuffle_read_local_bytes  BIGINT,
  shuffle_read_remote_bytes BIGINT,
  shuffle_write_bytes     BIGINT,
  shuffle_fetch_wait_ms   BIGINT,
  disk_bytes_spilled      BIGINT,
  memory_bytes_spilled    BIGINT,
  failed                  BOOLEAN,

  -- pre-computed skew (no self-join at read time)
  stage_p50_duration_ms   DOUBLE,
  stage_p95_duration_ms   DOUBLE,
  stage_task_count        INT,
  skew_ratio              DOUBLE        COMMENT 'duration / p50 — >2x is suspicious',
  skew_severity           STRING        COMMENT 'NORMAL | MODERATE | SEVERE',
  gc_pct                  DOUBLE        GENERATED ALWAYS AS (
    CASE WHEN duration_ms > 0 THEN jvm_gc_time_ms * 100.0 / duration_ms END
  ),

  -- parent hierarchy (resolved at write time)
  stage_id                INT,
  stage_name              STRING,
  job_id                  INT,
  sql_execution_id        STRING,
  app_id                  STRING,
  cluster_id              STRING,
  workspace_url           STRING,
  workspace_id            STRING,

  -- ── from system.compute.clusters ──────────────────────────────────────────
  worker_node_type        STRING        COMMENT 'Instance type this executor runs on',
  worker_count            BIGINT,
  max_autoscale_workers   BIGINT,

  -- ── from system.compute.node_timeline (matched to task time window) ───────
  node_cpu_user_pct       DOUBLE        COMMENT 'Node CPU user% during this task',
  node_cpu_system_pct     DOUBLE        COMMENT 'Node CPU system% during this task',
  node_cpu_wait_pct       DOUBLE        COMMENT 'Node CPU iowait% during this task',
  node_mem_used_pct       DOUBLE        COMMENT 'Node memory% during this task',
  node_mem_swap_pct       DOUBLE        COMMENT 'Node swap% during this task',
  node_network_sent_bytes BIGINT,
  node_network_recv_bytes BIGINT,

  -- ── computed: was this task bottlenecked by infra? ────────────────────────
  infra_bottleneck        STRING        GENERATED ALWAYS AS (
    CASE
      WHEN node_cpu_user_pct + node_cpu_system_pct > 90 THEN 'CPU_SATURATED'
      WHEN node_mem_used_pct > 95                       THEN 'MEMORY_PRESSURE'
      WHEN node_cpu_wait_pct > 20                       THEN 'IO_WAIT'
      WHEN node_mem_swap_pct > 5                        THEN 'SWAPPING'
      WHEN gc_pct > 30                                  THEN 'GC_PRESSURE'
      WHEN skew_severity = 'SEVERE'                     THEN 'DATA_SKEW'
    END
  )                                     COMMENT 'Auto-classified bottleneck (NULL = healthy)',

  -- ── deep links ────────────────────────────────────────────────────────────
  link_stage_spark_ui     STRING
)
USING delta
CLUSTER BY (date, app_id, stage_id, executor_id)
COMMENT 'Gold: per-task analysis — OTLP metrics + node-level infra + auto bottleneck classification'
TBLPROPERTIES ('delta.parquet.compression.codec' = 'zstd');


-- ─────────────────────────────────────────────────────────────────────────────
-- 3. gold_cluster_efficiency
--
-- One row per cluster per hour. Answers "am I right-sized? wasting money?"
--
-- ⚠️  CLASSIC COMPUTE ONLY — Serverless has no system.compute.clusters or
-- system.compute.node_timeline. For serverless cost/usage tracking, see
-- gold_serverless_usage (table 4) which uses billing.usage + query.history.
--
-- Fuses:
--   OTLP metrics        → executor count, GC totals, active tasks
--   node_timeline       → actual CPU/mem utilization across all nodes
--   billing.usage       → DBUs burned this hour
--   list_prices         → cost in USD
--   clusters            → provisioned capacity (node types, worker count)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE ${catalog}.${schema}.gold_cluster_efficiency (

  -- ── identity ──────────────────────────────────────────────────────────────
  cluster_id              STRING        NOT NULL,
  hour                    TIMESTAMP     NOT NULL  COMMENT 'Truncated to hour',
  date                    DATE          NOT NULL,

  -- ── from system.compute.clusters ──────────────────────────────────────────
  cluster_name            STRING,
  cluster_source          STRING,
  driver_node_type        STRING,
  worker_node_type        STRING,
  worker_count            BIGINT,
  min_autoscale_workers   BIGINT,
  max_autoscale_workers   BIGINT,
  dbr_version             STRING,
  data_security_mode      STRING,

  -- ── from system.compute.node_timeline (aggregated across all nodes) ───────
  active_node_count       INT           COMMENT 'Distinct nodes seen this hour',
  avg_cpu_user_pct        DOUBLE        COMMENT 'Avg CPU user% across all nodes',
  avg_cpu_system_pct      DOUBLE,
  avg_cpu_wait_pct        DOUBLE,
  max_cpu_pct             DOUBLE        COMMENT 'Peak CPU (user+system) any single node',
  avg_mem_used_pct        DOUBLE,
  max_mem_used_pct        DOUBLE        COMMENT 'Peak memory% any single node',
  total_network_sent_bytes BIGINT,
  total_network_recv_bytes BIGINT,

  -- ── from OTLP metrics (executor-level) ────────────────────────────────────
  otel_executor_count     INT           COMMENT 'Max active executors from OTLP metrics',
  otel_total_gc_time_ms   BIGINT        COMMENT 'Sum of GC time across executors',
  otel_total_task_time_ms BIGINT        COMMENT 'Sum of task execution time',

  -- ── from OTLP spans (workload activity) ───────────────────────────────────
  sql_queries_started     INT           COMMENT 'SQL executions started this hour',
  sql_queries_failed      INT,
  jobs_started            INT,
  stages_completed        INT,
  tasks_completed         BIGINT,
  total_shuffle_bytes     BIGINT        COMMENT 'Total shuffle read+write this hour',
  total_spill_bytes       BIGINT        COMMENT 'Total disk spill this hour',

  -- ── from system.billing.usage ─────────────────────────────────────────────
  dbus_consumed           DECIMAL(38,6),
  sku_name                STRING,
  billing_origin_product  STRING,

  -- ── from system.billing.list_prices ───────────────────────────────────────
  cost_usd                DECIMAL(38,6) COMMENT 'dbus * list_price',

  -- ── computed efficiency metrics ───────────────────────────────────────────
  cpu_utilization_pct     DOUBLE        GENERATED ALWAYS AS (
    avg_cpu_user_pct + avg_cpu_system_pct
  )                                     COMMENT 'Total CPU utilization',

  is_idle                 BOOLEAN       GENERATED ALWAYS AS (
    sql_queries_started = 0 AND jobs_started = 0 AND tasks_completed = 0
  )                                     COMMENT 'No workload activity this hour',

  cost_per_query          DOUBLE        GENERATED ALWAYS AS (
    CASE WHEN sql_queries_started > 0
      THEN CAST(cost_usd AS DOUBLE) / sql_queries_started
    END
  ),

  efficiency_rating       STRING        GENERATED ALWAYS AS (
    CASE
      WHEN sql_queries_started = 0 AND jobs_started = 0 THEN 'IDLE'
      WHEN avg_cpu_user_pct + avg_cpu_system_pct < 10    THEN 'UNDERUTILIZED'
      WHEN avg_cpu_user_pct + avg_cpu_system_pct < 40    THEN 'LOW'
      WHEN avg_cpu_user_pct + avg_cpu_system_pct < 70    THEN 'MODERATE'
      WHEN avg_cpu_user_pct + avg_cpu_system_pct < 90    THEN 'GOOD'
      ELSE 'SATURATED'
    END
  )                                     COMMENT 'Auto-classified: IDLE | UNDERUTILIZED | LOW | MODERATE | GOOD | SATURATED',

  -- ── deep links ────────────────────────────────────────────────────────────
  workspace_url           STRING,
  workspace_id            STRING,
  link_cluster_spark_ui   STRING,
  link_cluster_config     STRING        COMMENT 'Databricks → cluster config page'
)
USING delta
CLUSTER BY (date, cluster_id)
COMMENT 'Gold: hourly cluster efficiency — node utilization + billing + workload activity'
TBLPROPERTIES ('delta.parquet.compression.codec' = 'zstd');


-- ─────────────────────────────────────────────────────────────────────────────
-- 4. gold_serverless_usage
--
-- One row per hour. Serverless analog of gold_cluster_efficiency.
-- Answers "what did serverless cost, and what ran on it?"
--
-- Unlike classic clusters, serverless has:
--   ✓ system.billing.usage           → DBUs, SKU
--   ✓ system.billing.list_prices     → $/DBU
--   ✓ system.query.history           → query count, bytes, durations
--   ✓ OTLP Connect spans             → RPC count, row counts, operation timing
--   ✗ system.compute.clusters        → NO (no cluster config)
--   ✗ system.compute.node_timeline   → NO (no node-level metrics)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE ${catalog}.${schema}.gold_serverless_usage (

  -- ── identity ──────────────────────────────────────────────────────────────
  hour                    TIMESTAMP     NOT NULL  COMMENT 'Truncated to hour',
  date                    DATE          NOT NULL,
  workspace_id            STRING,

  -- ── from system.billing.usage ─────────────────────────────────────────────
  dbus_consumed           DECIMAL(38,6),
  sku_name                STRING        COMMENT 'e.g. ENTERPRISE_SERVERLESS_REAL_TIME_INFERENCE',
  billing_origin_product  STRING,

  -- ── from system.billing.list_prices ───────────────────────────────────────
  cost_usd                DECIMAL(38,6) COMMENT 'dbus * list_price',

  -- ── from system.query.history (serverless queries this hour) ──────────────
  queries_started         INT           COMMENT 'Distinct statements started this hour',
  queries_finished        INT,
  queries_failed          INT,
  total_query_duration_ms BIGINT        COMMENT 'Sum of total_duration_ms across all queries',
  total_read_bytes        BIGINT,
  total_produced_rows     BIGINT,
  total_shuffle_read_bytes BIGINT,
  total_spill_bytes       BIGINT,
  total_task_duration_ms  BIGINT        COMMENT 'Sum of all task durations (from query.history)',
  cache_hit_count         INT           COMMENT 'Queries served from result cache',

  -- ── from OTLP Connect spans (spark.connect.*) ────────────────────────────
  rpc_count               INT           COMMENT 'Total Connect RPC spans this hour',
  rpc_error_count         INT,
  total_rpc_duration_ms   BIGINT,
  total_rpc_rows          BIGINT        COMMENT 'Sum of connect_total_rows across RPCs',
  distinct_sessions       INT           COMMENT 'Distinct spark.connect.session_id values',
  distinct_operations     INT           COMMENT 'Distinct spark.connect.operation_id values',

  -- ── computed ──────────────────────────────────────────────────────────────
  cost_per_query          DOUBLE        GENERATED ALWAYS AS (
    CASE WHEN queries_started > 0
      THEN CAST(cost_usd AS DOUBLE) / queries_started
    END
  ),
  avg_query_duration_ms   DOUBLE        GENERATED ALWAYS AS (
    CASE WHEN queries_finished > 0
      THEN total_query_duration_ms * 1.0 / queries_finished
    END
  ),
  error_rate_pct          DOUBLE        GENERATED ALWAYS AS (
    CASE WHEN queries_started > 0
      THEN queries_failed * 100.0 / queries_started
    END
  )
)
USING delta
CLUSTER BY (date)
COMMENT 'Gold: hourly serverless usage — billing + query.history + Connect RPC activity (no node-level metrics)'
TBLPROPERTIES ('delta.parquet.compression.codec' = 'zstd');


-- =============================================================================
-- ETL: gold_query_performance (Classic path)
--
-- Join keys:
--   OTLP resource.attributes:"databricks.cluster.id" → clusters.cluster_id
--   OTLP resource.attributes:"databricks.job.id"     → jobs.job_id (cast to string)
--   OTLP resource.attributes:"databricks.job.run.id" → job_run_timeline.run_id
--   billing.usage: cluster_id + overlapping time window
--   list_prices: sku_name + price effective date
-- =============================================================================

/*
WITH otel_sql AS (
  -- SQL execution spans with resource context + child stage aggregates
  SELECT ...  -- (same span hierarchy resolution as before)
),

cluster_config AS (
  -- Latest cluster config (clusters table has SCD rows)
  SELECT *, ROW_NUMBER() OVER (PARTITION BY cluster_id ORDER BY change_time DESC) AS rn
  FROM system.compute.clusters
  WHERE delete_time IS NULL
),

hourly_billing AS (
  -- DBUs per cluster per hour
  SELECT
    usage_metadata.cluster_id                     AS cluster_id,
    DATE_TRUNC('HOUR', usage_start_time)          AS hour,
    SUM(usage_quantity)                            AS dbus,
    FIRST(sku_name)                               AS sku_name,
    FIRST(billing_origin_product)                  AS billing_origin_product
  FROM system.billing.usage
  WHERE usage_metadata.cluster_id IS NOT NULL
    AND usage_date >= current_date() - INTERVAL 2 DAYS
  GROUP BY 1, 2
),

prices AS (
  SELECT sku_name, pricing.default AS price_per_dbu
  FROM system.billing.list_prices
  WHERE currency_code = 'USD'
    AND usage_unit = 'DBU'
    AND price_end_time IS NULL  -- current price
),

job_info AS (
  SELECT job_id, name, creator_user_name, trigger_type, tags
  FROM system.lakeflow.jobs
  WHERE delete_time IS NULL
),

job_runs AS (
  SELECT
    job_id, run_id, result_state, trigger_type,
    queue_duration_seconds, setup_duration_seconds,
    execution_duration_seconds, cleanup_duration_seconds
  FROM system.lakeflow.job_run_timeline
  WHERE period_start_time >= current_date() - INTERVAL 2 DAYS
)

INSERT INTO ${catalog}.${schema}.gold_query_performance
SELECT
  q.*,

  -- cluster config
  c.cluster_name, c.driver_node_type, c.worker_node_type,
  c.worker_count, c.min_autoscale_workers, c.max_autoscale_workers,
  c.dbr_version, c.cluster_source, c.data_security_mode,

  -- billing: apportion hourly DBUs to this query's fraction of the hour
  b.dbus * (q.duration_ms / 3600000.0)           AS dbus_consumed,
  b.sku_name,
  b.billing_origin_product,

  -- cost
  p.price_per_dbu,
  b.dbus * (q.duration_ms / 3600000.0) * p.price_per_dbu AS estimated_cost_usd,

  -- job metadata
  j.name, j.creator_user_name, j.trigger_type, j.tags,

  -- job run context
  q.databricks_job_id, q.databricks_run_id,
  jr.result_state, jr.trigger_type,
  jr.queue_duration_seconds, jr.setup_duration_seconds,
  jr.execution_duration_seconds, jr.cleanup_duration_seconds,

  -- query.history correlation (best-effort time+cluster match)
  qh.statement_id,
  qh.read_rows, qh.read_bytes, qh.produced_rows,
  qh.shuffle_read_bytes, qh.spilled_local_bytes,
  qh.from_result_cache, qh.total_task_duration_ms,

  -- links
  CONCAT('https://', q.workspace_url,
    '/driver-proxy-api/o/', q.workspace_id, '/', q.cluster_id,
    '/40/SparkUI/SQL/execution/?id=', q.sql_execution_id),
  CONCAT('https://', q.workspace_url,
    '/#setting/clusters/', q.cluster_id, '/sparkUi'),
  CASE WHEN q.databricks_job_id IS NOT NULL
    THEN CONCAT('https://', q.workspace_url,
      '/#job/', q.databricks_job_id, '/run/', q.databricks_run_id)
  END,
  CASE WHEN qh.statement_id IS NOT NULL
    THEN CONCAT('https://', q.workspace_url,
      '/sql/history?query_id=', qh.statement_id)
  END

FROM otel_sql q
LEFT JOIN cluster_config c
  ON  q.cluster_id = c.cluster_id AND c.rn = 1
LEFT JOIN hourly_billing b
  ON  q.cluster_id = b.cluster_id
  AND DATE_TRUNC('HOUR', q.start_ts) = b.hour
LEFT JOIN prices p
  ON  b.sku_name = p.sku_name
LEFT JOIN job_info j
  ON  q.databricks_job_id = j.job_id
LEFT JOIN job_runs jr
  ON  q.databricks_job_id = jr.job_id
  AND q.databricks_run_id = jr.run_id
LEFT JOIN system.query.history qh
  ON  qh.compute.cluster_id = q.cluster_id
  AND qh.start_time BETWEEN q.start_ts - INTERVAL 5 SECONDS
                         AND q.start_ts + INTERVAL 5 SECONDS
  AND qh.execution_status = 'FINISHED';
*/


-- =============================================================================
-- ETL: gold_query_performance (Serverless/Connect path)
--
-- Source: spark.connect.* RPC spans from otel_spans
-- Joins:  billing.usage, list_prices, jobs, job_run_timeline, query.history
-- Skips:  system.compute.clusters (not available), node_timeline (not available)
-- =============================================================================

/*
WITH otel_connect AS (
  -- Connect RPC spans: ExecutePlan, ReattachExecute, AnalyzePlan
  SELECT
    trace_id,
    span_id,
    NULL AS sql_execution_id,  -- not available on Connect
    DATE(time) AS date,

    'serverless' AS compute_type,

    -- timing
    NULL AS sql_description,  -- populated from query.history below
    NULL AS physical_plan,
    time AS start_ts,
    TIMESTAMPADD(MICROSECOND, CAST(end_time_unix_nano / 1000 AS BIGINT),
      TIMESTAMP '1970-01-01') AS end_ts,
    (end_time_unix_nano - start_time_unix_nano) / 1e6 AS duration_ms,
    status.code AS status_code,
    status.message AS status_message,

    -- resource context
    variant_get(resource.attributes, '$["service.instance.id"]', 'STRING')   AS app_id,
    variant_get(resource.attributes, '$["service.name"]', 'STRING')          AS app_name,
    variant_get(resource.attributes, '$["service.name"]', 'STRING')          AS service_name,
    variant_get(resource.attributes, '$["telemetry.sdk.version"]', 'STRING') AS otel_version,
    variant_get(resource.attributes, '$["databricks.workspace.url"]', 'STRING') AS workspace_url,
    variant_get(resource.attributes, '$["databricks.workspace.id"]', 'STRING')  AS workspace_id,
    variant_get(resource.attributes, '$["databricks.cluster.id"]', 'STRING')    AS cluster_id,
    variant_get(resource.attributes, '$["databricks.user"]', 'STRING')          AS databricks_user,

    -- Connect-specific
    variant_get(attributes, '$["spark.connect.operation_id"]', 'STRING')        AS connect_operation_id,
    variant_get(attributes, '$["spark.connect.session_id"]', 'STRING')          AS connect_session_id,
    variant_get(attributes, '$["spark.connect.server_session_id"]', 'STRING')   AS connect_server_session_id,
    REGEXP_EXTRACT(name, 'spark\\.connect\\.(\\w+)', 1)                         AS connect_method,
    CAST(variant_get(attributes, '$["spark.connect.response_count"]', 'BIGINT') AS BIGINT) AS connect_response_count,
    CAST(variant_get(attributes, '$["spark.connect.total_rows"]', 'BIGINT') AS BIGINT)     AS connect_total_rows,
    -- TODO: extract plan metrics from span events into ARRAY<STRUCT>

    -- child spans: all NULL for serverless
    NULL AS job_count,
    NULL AS stage_count,
    NULL AS task_count,
    NULL AS total_input_bytes,
    NULL AS total_output_bytes,
    NULL AS total_shuffle_read_bytes,
    NULL AS total_shuffle_write_bytes,
    NULL AS total_spill_disk_bytes,
    NULL AS total_spill_memory_bytes,
    NULL AS max_stage_duration_ms,
    NULL AS max_stage_spill_bytes,
    NULL AS slowest_stage_name,
    NULL AS stages,

    -- job context from resource attributes
    variant_get(resource.attributes, '$["databricks.job.id"]', 'STRING') AS databricks_job_id,
    variant_get(resource.attributes, '$["databricks.job.run.id"]', 'STRING') AS databricks_run_id

  FROM ${catalog}.${schema}.otel_spans
  WHERE date >= current_date() - INTERVAL 2 DAYS
    AND name LIKE 'spark.connect.%'
    AND variant_get(resource.attributes, '$["databricks.compute.type"]', 'STRING') = 'serverless'
),

-- Reuse same CTE definitions as classic path for billing, prices, jobs, job_runs
-- ... (hourly_billing, prices, job_info, job_runs CTEs identical to classic)

INSERT INTO ${catalog}.${schema}.gold_query_performance
SELECT
  q.*,
  -- plan_metrics placeholder
  NULL AS connect_plan_metrics,

  -- cluster config: all NULL for serverless
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,

  -- billing
  b.dbus * (q.duration_ms / 3600000.0) AS dbus_consumed,
  b.sku_name, b.billing_origin_product,
  p.price_per_dbu,
  b.dbus * (q.duration_ms / 3600000.0) * p.price_per_dbu AS estimated_cost_usd,

  -- job metadata
  j.name, j.creator_user_name, j.trigger_type, j.tags,

  -- job run context
  q.databricks_job_id, q.databricks_run_id,
  jr.result_state, jr.trigger_type,
  jr.queue_duration_seconds, jr.setup_duration_seconds,
  jr.execution_duration_seconds, jr.cleanup_duration_seconds,

  -- query.history correlation
  qh.statement_id,
  qh.read_rows, qh.read_bytes, qh.produced_rows,
  qh.shuffle_read_bytes, qh.spilled_local_bytes,
  qh.from_result_cache, qh.total_task_duration_ms,

  -- links (no Spark UI for serverless; query history is primary)
  NULL AS link_sql_spark_ui,
  NULL AS link_cluster_spark_ui,
  CASE WHEN q.databricks_job_id IS NOT NULL
    THEN CONCAT('https://', q.workspace_url,
      '/#job/', q.databricks_job_id, '/run/', q.databricks_run_id)
  END,
  CASE WHEN qh.statement_id IS NOT NULL
    THEN CONCAT('https://', q.workspace_url,
      '/sql/history?query_id=', qh.statement_id)
  END

FROM otel_connect q
LEFT JOIN hourly_billing b
  ON  q.cluster_id = b.cluster_id
  AND DATE_TRUNC('HOUR', q.start_ts) = b.hour
LEFT JOIN prices p
  ON  b.sku_name = p.sku_name
LEFT JOIN job_info j
  ON  q.databricks_job_id = j.job_id
LEFT JOIN job_runs jr
  ON  q.databricks_job_id = jr.job_id
  AND q.databricks_run_id = jr.run_id
LEFT JOIN system.query.history qh
  ON  qh.compute.cluster_id = q.cluster_id
  AND qh.start_time BETWEEN q.start_ts - INTERVAL 5 SECONDS
                         AND q.start_ts + INTERVAL 5 SECONDS
  AND qh.execution_status = 'FINISHED';
*/


-- =============================================================================
-- ETL: gold_task_analysis (Classic only)
--
-- Join: OTLP task span → node_timeline on (cluster_id, host/private_ip, time)
-- =============================================================================

/*
WITH otel_tasks AS (
  -- Task spans with resolved hierarchy + stage percentiles (same as before)
  SELECT ...
),

cluster_config AS (
  SELECT cluster_id, worker_node_type, worker_count, max_autoscale_workers,
         ROW_NUMBER() OVER (PARTITION BY cluster_id ORDER BY change_time DESC) AS rn
  FROM system.compute.clusters
),

-- Match node metrics to the task's time window
-- node_timeline reports ~1min granularity; avg over the task's execution window
node_metrics AS (
  SELECT
    cluster_id, private_ip,
    start_time, end_time,
    cpu_user_percent, cpu_system_percent, cpu_wait_percent,
    mem_used_percent, mem_swap_percent,
    network_sent_bytes, network_received_bytes
  FROM system.compute.node_timeline
  WHERE NOT driver
    AND start_time >= current_date() - INTERVAL 2 DAYS
)

INSERT INTO ${catalog}.${schema}.gold_task_analysis
SELECT
  t.*,

  c.worker_node_type, c.worker_count, c.max_autoscale_workers,

  -- node-level infra metrics (averaged over task window)
  AVG(n.cpu_user_percent)       AS node_cpu_user_pct,
  AVG(n.cpu_system_percent)     AS node_cpu_system_pct,
  AVG(n.cpu_wait_percent)       AS node_cpu_wait_pct,
  AVG(n.mem_used_percent)       AS node_mem_used_pct,
  AVG(n.mem_swap_percent)       AS node_mem_swap_pct,
  SUM(n.network_sent_bytes)     AS node_network_sent_bytes,
  SUM(n.network_received_bytes) AS node_network_recv_bytes,
  -- infra_bottleneck is generated

  CONCAT('https://', t.workspace_url,
    '/driver-proxy-api/o/', t.workspace_id, '/', t.cluster_id,
    '/40/SparkUI/stages/stage/?id=', t.stage_id,
    '&attempt=', t.stage_attempt_id)

FROM otel_tasks t
LEFT JOIN cluster_config c
  ON  t.cluster_id = c.cluster_id AND c.rn = 1
LEFT JOIN node_metrics n
  ON  t.cluster_id = n.cluster_id
  AND t.host = n.private_ip
  AND n.start_time < t.end_ts
  AND n.end_time > t.start_ts
GROUP BY ALL;  -- aggregate node_timeline rows that overlap the task window
*/


-- =============================================================================
-- ETL: gold_cluster_efficiency
--
-- Hourly rollup. node_timeline + billing + OTLP spans + OTLP metrics.
-- =============================================================================

/*
WITH hours AS (
  SELECT EXPLODE(SEQUENCE(
    DATE_TRUNC('HOUR', current_timestamp() - INTERVAL 2 DAYS),
    DATE_TRUNC('HOUR', current_timestamp()),
    INTERVAL 1 HOUR
  )) AS hour
),

node_hourly AS (
  SELECT
    cluster_id,
    DATE_TRUNC('HOUR', start_time) AS hour,
    COUNT(DISTINCT instance_id)    AS active_nodes,
    AVG(cpu_user_percent)          AS avg_cpu_user,
    AVG(cpu_system_percent)        AS avg_cpu_system,
    AVG(cpu_wait_percent)          AS avg_cpu_wait,
    MAX(cpu_user_percent + cpu_system_percent) AS max_cpu,
    AVG(mem_used_percent)          AS avg_mem,
    MAX(mem_used_percent)          AS max_mem,
    SUM(network_sent_bytes)        AS net_sent,
    SUM(network_received_bytes)    AS net_recv
  FROM system.compute.node_timeline
  WHERE start_time >= current_date() - INTERVAL 2 DAYS
    AND NOT driver
  GROUP BY cluster_id, DATE_TRUNC('HOUR', start_time)
),

billing_hourly AS (
  SELECT
    usage_metadata.cluster_id AS cluster_id,
    DATE_TRUNC('HOUR', usage_start_time) AS hour,
    SUM(usage_quantity)        AS dbus,
    FIRST(sku_name)            AS sku,
    FIRST(billing_origin_product) AS product
  FROM system.billing.usage
  WHERE usage_metadata.cluster_id IS NOT NULL
    AND usage_date >= current_date() - INTERVAL 2 DAYS
  GROUP BY 1, 2
),

otel_workload AS (
  SELECT
    resource.attributes:"databricks.cluster.id"::STRING AS cluster_id,
    DATE_TRUNC('HOUR', time) AS hour,
    COUNT(CASE WHEN name LIKE 'sql.%' THEN 1 END)                    AS sql_started,
    COUNT(CASE WHEN name LIKE 'sql.%' AND status.code = 'STATUS_CODE_ERROR' THEN 1 END) AS sql_failed,
    COUNT(CASE WHEN name LIKE 'spark.job%' THEN 1 END)               AS jobs_started,
    COUNT(CASE WHEN name LIKE 'spark.stage%' THEN 1 END)             AS stages_done,
    COUNT(CASE WHEN name LIKE 'spark.task%' THEN 1 END)              AS tasks_done,
    SUM(CASE WHEN name LIKE 'spark.stage%'
      THEN COALESCE(attributes:"spark.stage.shuffle.read.bytes"::BIGINT, 0)
         + COALESCE(attributes:"spark.stage.shuffle.write.bytes"::BIGINT, 0)
    END)                                                              AS shuffle_bytes,
    SUM(CASE WHEN name LIKE 'spark.stage%'
      THEN COALESCE(attributes:"spark.stage.spill.disk.bytes"::BIGINT, 0)
    END)                                                              AS spill_bytes
  FROM ${catalog}.${schema}.otel_spans
  WHERE date >= current_date() - INTERVAL 2 DAYS
  GROUP BY 1, 2
),

cluster_config AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY cluster_id ORDER BY change_time DESC) AS rn
  FROM system.compute.clusters
  WHERE delete_time IS NULL
),

prices AS (
  SELECT sku_name, pricing.default AS price
  FROM system.billing.list_prices
  WHERE currency_code = 'USD' AND usage_unit = 'DBU' AND price_end_time IS NULL
)

INSERT INTO ${catalog}.${schema}.gold_cluster_efficiency
SELECT
  COALESCE(n.cluster_id, b.cluster_id, w.cluster_id) AS cluster_id,
  COALESCE(n.hour, b.hour, w.hour)                   AS hour,
  DATE(COALESCE(n.hour, b.hour, w.hour))              AS date,

  c.cluster_name, c.cluster_source,
  c.driver_node_type, c.worker_node_type,
  c.worker_count, c.min_autoscale_workers, c.max_autoscale_workers,
  c.dbr_version, c.data_security_mode,

  n.active_nodes, n.avg_cpu_user, n.avg_cpu_system, n.avg_cpu_wait,
  n.max_cpu, n.avg_mem, n.max_mem, n.net_sent, n.net_recv,

  NULL AS otel_executor_count,  -- TODO: from OTLP metrics
  NULL AS otel_total_gc_time_ms,
  NULL AS otel_total_task_time_ms,

  w.sql_started, w.sql_failed, w.jobs_started,
  w.stages_done, w.tasks_done, w.shuffle_bytes, w.spill_bytes,

  b.dbus, b.sku, b.product,
  b.dbus * p.price AS cost_usd,
  -- generated columns: cpu_utilization_pct, is_idle, cost_per_query, efficiency_rating

  c.workspace_url, c.workspace_id,  -- TODO: resolve from resource attrs
  CONCAT('https://', '...', '/#setting/clusters/', COALESCE(n.cluster_id, b.cluster_id), '/sparkUi'),
  CONCAT('https://', '...', '/#setting/clusters/', COALESCE(n.cluster_id, b.cluster_id), '/configuration')

FROM node_hourly n
FULL OUTER JOIN billing_hourly b ON n.cluster_id = b.cluster_id AND n.hour = b.hour
FULL OUTER JOIN otel_workload w  ON n.cluster_id = w.cluster_id AND n.hour = w.hour
LEFT JOIN cluster_config c       ON COALESCE(n.cluster_id, b.cluster_id, w.cluster_id) = c.cluster_id AND c.rn = 1
LEFT JOIN prices p               ON b.sku = p.sku_name;
*/


-- =============================================================================
-- ETL: gold_serverless_usage
--
-- Hourly rollup. billing.usage + query.history + OTLP Connect spans.
-- =============================================================================

/*
WITH serverless_billing AS (
  SELECT
    DATE_TRUNC('HOUR', usage_start_time) AS hour,
    SUM(usage_quantity)                  AS dbus,
    FIRST(sku_name)                      AS sku_name,
    FIRST(billing_origin_product)        AS product
  FROM system.billing.usage
  WHERE usage_date >= current_date() - INTERVAL 2 DAYS
    AND sku_name LIKE '%SERVERLESS%'
  GROUP BY 1
),

serverless_queries AS (
  SELECT
    DATE_TRUNC('HOUR', start_time) AS hour,
    COUNT(*)                                    AS queries_started,
    COUNT(CASE WHEN execution_status = 'FINISHED' THEN 1 END) AS queries_finished,
    COUNT(CASE WHEN execution_status = 'FAILED' THEN 1 END)   AS queries_failed,
    SUM(total_duration_ms)                      AS total_query_duration_ms,
    SUM(read_bytes)                             AS total_read_bytes,
    SUM(produced_rows)                          AS total_produced_rows,
    SUM(shuffle_read_bytes)                     AS total_shuffle_read_bytes,
    SUM(spilled_local_bytes)                    AS total_spill_bytes,
    SUM(total_task_duration_ms)                 AS total_task_duration_ms,
    COUNT(CASE WHEN from_result_cache THEN 1 END) AS cache_hit_count
  FROM system.query.history
  WHERE start_time >= current_date() - INTERVAL 2 DAYS
    AND compute.cluster_id IN (
      -- Filter to serverless clusters using billing correlation
      SELECT DISTINCT usage_metadata.cluster_id
      FROM system.billing.usage
      WHERE sku_name LIKE '%SERVERLESS%'
        AND usage_date >= current_date() - INTERVAL 2 DAYS
    )
  GROUP BY 1
),

connect_rpc AS (
  SELECT
    DATE_TRUNC('HOUR', time) AS hour,
    COUNT(*)                                                               AS rpc_count,
    COUNT(CASE WHEN status.code = 'STATUS_CODE_ERROR' THEN 1 END)         AS rpc_error_count,
    SUM((end_time_unix_nano - start_time_unix_nano) / 1e6)                 AS total_rpc_duration_ms,
    SUM(CAST(variant_get(attributes, '$["spark.connect.total_rows"]', 'BIGINT') AS BIGINT)) AS total_rpc_rows,
    COUNT(DISTINCT variant_get(attributes, '$["spark.connect.session_id"]', 'STRING'))      AS distinct_sessions,
    COUNT(DISTINCT variant_get(attributes, '$["spark.connect.operation_id"]', 'STRING'))     AS distinct_operations
  FROM ${catalog}.${schema}.otel_spans
  WHERE date >= current_date() - INTERVAL 2 DAYS
    AND name LIKE 'spark.connect.%'
    AND variant_get(resource.attributes, '$["databricks.compute.type"]', 'STRING') = 'serverless'
  GROUP BY 1
),

prices AS (
  SELECT sku_name, pricing.default AS price
  FROM system.billing.list_prices
  WHERE currency_code = 'USD' AND usage_unit = 'DBU' AND price_end_time IS NULL
)

INSERT INTO ${catalog}.${schema}.gold_serverless_usage
SELECT
  COALESCE(b.hour, q.hour, r.hour) AS hour,
  DATE(COALESCE(b.hour, q.hour, r.hour)) AS date,
  NULL AS workspace_id,  -- TODO: resolve from resource attrs

  b.dbus, b.sku_name, b.product,
  b.dbus * p.price AS cost_usd,

  q.queries_started, q.queries_finished, q.queries_failed,
  q.total_query_duration_ms, q.total_read_bytes, q.total_produced_rows,
  q.total_shuffle_read_bytes, q.total_spill_bytes, q.total_task_duration_ms,
  q.cache_hit_count,

  r.rpc_count, r.rpc_error_count, r.total_rpc_duration_ms,
  r.total_rpc_rows, r.distinct_sessions, r.distinct_operations
  -- generated: cost_per_query, avg_query_duration_ms, error_rate_pct

FROM serverless_billing b
FULL OUTER JOIN serverless_queries q ON b.hour = q.hour
FULL OUTER JOIN connect_rpc r        ON b.hour = r.hour
LEFT JOIN prices p                   ON b.sku_name = p.sku_name;
*/


-- ─────────────────────────────────────────────────────────────────────────────
-- 5. gold_query_health_live  (VIEW — always reads current state)
--
-- Real-time detection of struggling in-flight queries.
-- Not a table — this is a live lens, not a batch artifact.
-- Use for dashboards, alerts, and "what's broken right now?"
--
-- Supports BOTH Classic and Serverless:
--   Classic    → full signal suite (child spans + node health + baselines)
--   Serverless → partial signals (query.history duration + baselines only;
--                no child span evidence, no node health). Signals that depend
--                on task/stage spans or node_timeline produce NULL for serverless.
--
-- The trick: SQL-level spans don't exist until the query finishes.
-- But child spans (tasks, stages, jobs) land as they complete. And
-- system.query.history shows RUNNING queries immediately. So we:
--
--   1. Find running queries         → system.query.history
--   2. Find their child evidence    → otel_spans (Classic only)
--   3. Get current node health      → system.compute.node_timeline (Classic only)
--   4. Compare to historical norms  → gold_query_performance (both)
--   5. Score struggle signals       → heuristics → struggle_level
--
-- Struggle signals:
--   DURATION_ANOMALY  — running time already > p95 of similar past queries (both)
--   SPILL_STORM       — disk spill / input bytes > 20% (Classic only)
--   GC_PRESSURE       — avg task GC time / task duration > 30% (Classic only)
--   TASK_FAILURES     — failed tasks / total tasks > 10% (Classic only)
--   DATA_SKEW         — max task duration / median task duration > 5x (Classic only)
--   STALLED           — no task completions in last 5 minutes (Classic only)
--   NODE_SATURATED    — cluster avg CPU > 90% or mem > 95%
--   SHUFFLE_BOTTLENECK— shuffle fetch wait / task duration > 40%
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW ${catalog}.${schema}.gold_query_health_live AS

WITH running_queries AS (
  -- Currently in-flight queries from query.history
  SELECT
    statement_id,
    statement_text,
    compute.cluster_id                          AS cluster_id,
    start_time,
    UNIX_TIMESTAMP(CURRENT_TIMESTAMP())
      - UNIX_TIMESTAMP(start_time)              AS elapsed_seconds,
    total_duration_ms,
    read_rows,
    read_bytes,
    produced_rows,
    shuffle_read_bytes,
    spilled_local_bytes,
    total_task_duration_ms,
    query_source
  FROM system.query.history
  WHERE execution_status = 'RUNNING'
    AND start_time >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS
),

-- Child spans that have already landed for queries on these clusters
-- We correlate by cluster_id + time window (child spans started after query start)
child_evidence AS (
  SELECT
    resource.attributes:"databricks.cluster.id"::STRING       AS cluster_id,
    -- stage-level aggregates
    COUNT(CASE WHEN name LIKE 'spark.stage%' THEN 1 END)      AS stages_completed,
    COUNT(CASE WHEN name LIKE 'spark.task%' THEN 1 END)       AS tasks_completed,
    COUNT(CASE WHEN name LIKE 'spark.task%'
               AND status.code = 'STATUS_CODE_ERROR' THEN 1 END) AS tasks_failed,
    MAX(CASE WHEN name LIKE 'spark.task%'
      THEN (end_time_unix_nano - start_time_unix_nano) / 1e6 END) AS max_task_duration_ms,
    PERCENTILE_APPROX(
      CASE WHEN name LIKE 'spark.task%'
        THEN (end_time_unix_nano - start_time_unix_nano) / 1e6 END, 0.5
    )                                                          AS median_task_duration_ms,
    PERCENTILE_APPROX(
      CASE WHEN name LIKE 'spark.task%'
        THEN (end_time_unix_nano - start_time_unix_nano) / 1e6 END, 0.95
    )                                                          AS p95_task_duration_ms,

    -- task-level metrics from span attributes
    AVG(CASE WHEN name LIKE 'spark.task%'
      THEN attributes:"spark.task.jvm_gc_time"::DOUBLE END)   AS avg_task_gc_ms,
    AVG(CASE WHEN name LIKE 'spark.task%'
      THEN (end_time_unix_nano - start_time_unix_nano) / 1e6 END) AS avg_task_duration_ms,

    SUM(CASE WHEN name LIKE 'spark.stage%'
      THEN COALESCE(attributes:"spark.stage.spill.disk.bytes"::BIGINT, 0) END) AS total_spill_bytes,
    SUM(CASE WHEN name LIKE 'spark.stage%'
      THEN COALESCE(attributes:"spark.stage.input.bytes"::BIGINT, 0) END) AS total_input_bytes,
    SUM(CASE WHEN name LIKE 'spark.stage%'
      THEN COALESCE(attributes:"spark.stage.shuffle.read.bytes"::BIGINT, 0)
         + COALESCE(attributes:"spark.stage.shuffle.write.bytes"::BIGINT, 0) END) AS total_shuffle_bytes,

    -- last activity: when did the most recent child span finish?
    MAX(end_time_unix_nano)                                    AS last_span_end_ns,
    TIMESTAMPADD(
      MICROSECOND,
      CAST(MAX(end_time_unix_nano) / 1000 AS BIGINT),
      TIMESTAMP '1970-01-01'
    )                                                          AS last_activity_ts
  FROM ${catalog}.${schema}.otel_spans
  WHERE date >= CURRENT_DATE()
    AND start_time_unix_nano >= UNIX_TIMESTAMP(CURRENT_TIMESTAMP() - INTERVAL 24 HOURS) * 1000000000
    AND resource.attributes:"databricks.cluster.id"::STRING IN (
      SELECT cluster_id FROM running_queries
    )
  GROUP BY 1
),

-- Current node health for clusters with running queries
node_health AS (
  SELECT
    cluster_id,
    COUNT(DISTINCT instance_id)                AS active_nodes,
    AVG(cpu_user_percent + cpu_system_percent)  AS avg_cpu_pct,
    MAX(cpu_user_percent + cpu_system_percent)  AS max_cpu_pct,
    AVG(mem_used_percent)                      AS avg_mem_pct,
    MAX(mem_used_percent)                      AS max_mem_pct,
    AVG(mem_swap_percent)                      AS avg_swap_pct,
    AVG(cpu_wait_percent)                      AS avg_io_wait_pct
  FROM system.compute.node_timeline
  WHERE NOT driver
    AND start_time >= CURRENT_TIMESTAMP() - INTERVAL 15 MINUTES
    AND cluster_id IN (SELECT cluster_id FROM running_queries)
  GROUP BY 1
),

-- Historical baselines: what does "normal" look like for this cluster?
baselines AS (
  SELECT
    cluster_id,
    PERCENTILE_APPROX(duration_ms, 0.50)       AS hist_p50_duration_ms,
    PERCENTILE_APPROX(duration_ms, 0.95)       AS hist_p95_duration_ms,
    AVG(total_spill_disk_bytes)                 AS hist_avg_spill_bytes,
    AVG(total_shuffle_read_bytes + total_shuffle_write_bytes) AS hist_avg_shuffle_bytes
  FROM ${catalog}.${schema}.gold_query_performance
  WHERE date >= CURRENT_DATE() - INTERVAL 30 DAYS
    AND NOT is_error
    AND cluster_id IN (SELECT cluster_id FROM running_queries)
  GROUP BY 1
),

-- Cluster config for context
cluster_config AS (
  SELECT cluster_id, cluster_name, worker_node_type, worker_count,
         max_autoscale_workers, dbr_version,
         ROW_NUMBER() OVER (PARTITION BY cluster_id ORDER BY change_time DESC) AS rn
  FROM system.compute.clusters
  WHERE delete_time IS NULL
)

SELECT
  -- ── identity ──────────────────────────────────────────────────────────────
  q.statement_id,
  q.cluster_id,
  q.start_time,
  q.elapsed_seconds,

  -- ── query info ────────────────────────────────────────────────────────────
  LEFT(q.statement_text, 200)                  AS statement_preview,
  q.read_rows,
  q.read_bytes,
  q.total_task_duration_ms,

  -- ── child span evidence ───────────────────────────────────────────────────
  COALESCE(e.stages_completed, 0)              AS stages_completed,
  COALESCE(e.tasks_completed, 0)               AS tasks_completed,
  COALESCE(e.tasks_failed, 0)                  AS tasks_failed,
  e.max_task_duration_ms,
  e.median_task_duration_ms,
  e.p95_task_duration_ms,
  e.total_spill_bytes,
  e.total_input_bytes,
  e.total_shuffle_bytes,
  e.last_activity_ts,
  UNIX_TIMESTAMP(CURRENT_TIMESTAMP())
    - UNIX_TIMESTAMP(e.last_activity_ts)       AS seconds_since_last_activity,

  -- ── node health ───────────────────────────────────────────────────────────
  n.active_nodes,
  n.avg_cpu_pct,
  n.max_cpu_pct,
  n.avg_mem_pct,
  n.max_mem_pct,
  n.avg_swap_pct,
  n.avg_io_wait_pct,

  -- ── cluster config ────────────────────────────────────────────────────────
  c.cluster_name,
  c.worker_node_type,
  c.worker_count,
  c.max_autoscale_workers,
  c.dbr_version,

  -- ── historical baselines ──────────────────────────────────────────────────
  b.hist_p50_duration_ms,
  b.hist_p95_duration_ms,

  -- ── struggle signals (each is a boolean) ──────────────────────────────────
  q.elapsed_seconds * 1000 > COALESCE(b.hist_p95_duration_ms, 999999999)
                                               AS sig_duration_anomaly,
  CASE WHEN e.total_input_bytes > 0
    THEN e.total_spill_bytes * 100.0 / e.total_input_bytes > 20
    ELSE FALSE END                             AS sig_spill_storm,
  CASE WHEN e.avg_task_duration_ms > 0
    THEN e.avg_task_gc_ms * 100.0 / e.avg_task_duration_ms > 30
    ELSE FALSE END                             AS sig_gc_pressure,
  CASE WHEN e.tasks_completed > 0
    THEN e.tasks_failed * 100.0 / e.tasks_completed > 10
    ELSE FALSE END                             AS sig_task_failures,
  CASE WHEN e.median_task_duration_ms > 0
    THEN e.max_task_duration_ms / e.median_task_duration_ms > 5
    ELSE FALSE END                             AS sig_data_skew,
  UNIX_TIMESTAMP(CURRENT_TIMESTAMP())
    - UNIX_TIMESTAMP(e.last_activity_ts) > 300 AS sig_stalled,
  COALESCE(n.avg_cpu_pct > 90, FALSE)          AS sig_node_cpu_saturated,
  COALESCE(n.avg_mem_pct > 95, FALSE)          AS sig_node_mem_saturated,
  COALESCE(n.avg_swap_pct > 5, FALSE)          AS sig_swapping,
  COALESCE(n.avg_io_wait_pct > 20, FALSE)      AS sig_io_wait,

  -- ── struggle score (count of active signals) ─────────────────────────────
  (CASE WHEN q.elapsed_seconds * 1000 > COALESCE(b.hist_p95_duration_ms, 999999999) THEN 1 ELSE 0 END
   + CASE WHEN e.total_input_bytes > 0 AND e.total_spill_bytes * 100.0 / e.total_input_bytes > 20 THEN 1 ELSE 0 END
   + CASE WHEN e.avg_task_duration_ms > 0 AND e.avg_task_gc_ms * 100.0 / e.avg_task_duration_ms > 30 THEN 1 ELSE 0 END
   + CASE WHEN e.tasks_completed > 0 AND e.tasks_failed * 100.0 / e.tasks_completed > 10 THEN 1 ELSE 0 END
   + CASE WHEN e.median_task_duration_ms > 0 AND e.max_task_duration_ms / e.median_task_duration_ms > 5 THEN 1 ELSE 0 END
   + CASE WHEN UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(e.last_activity_ts) > 300 THEN 1 ELSE 0 END
   + CASE WHEN n.avg_cpu_pct > 90 THEN 1 ELSE 0 END
   + CASE WHEN n.avg_mem_pct > 95 THEN 1 ELSE 0 END
   + CASE WHEN n.avg_swap_pct > 5 THEN 1 ELSE 0 END
   + CASE WHEN n.avg_io_wait_pct > 20 THEN 1 ELSE 0 END
  )                                            AS struggle_score,

  -- ── classification ────────────────────────────────────────────────────────
  CASE
    WHEN (CASE WHEN q.elapsed_seconds * 1000 > COALESCE(b.hist_p95_duration_ms, 999999999) THEN 1 ELSE 0 END
        + CASE WHEN e.total_input_bytes > 0 AND e.total_spill_bytes * 100.0 / e.total_input_bytes > 20 THEN 1 ELSE 0 END
        + CASE WHEN e.avg_task_duration_ms > 0 AND e.avg_task_gc_ms * 100.0 / e.avg_task_duration_ms > 30 THEN 1 ELSE 0 END
        + CASE WHEN e.tasks_completed > 0 AND e.tasks_failed * 100.0 / e.tasks_completed > 10 THEN 1 ELSE 0 END
        + CASE WHEN e.median_task_duration_ms > 0 AND e.max_task_duration_ms / e.median_task_duration_ms > 5 THEN 1 ELSE 0 END
        + CASE WHEN UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(e.last_activity_ts) > 300 THEN 1 ELSE 0 END
        + CASE WHEN n.avg_cpu_pct > 90 THEN 1 ELSE 0 END
        + CASE WHEN n.avg_mem_pct > 95 THEN 1 ELSE 0 END
        + CASE WHEN n.avg_swap_pct > 5 THEN 1 ELSE 0 END
        + CASE WHEN n.avg_io_wait_pct > 20 THEN 1 ELSE 0 END
    ) = 0 THEN 'HEALTHY'
    WHEN (CASE WHEN q.elapsed_seconds * 1000 > COALESCE(b.hist_p95_duration_ms, 999999999) THEN 1 ELSE 0 END
        + CASE WHEN e.total_input_bytes > 0 AND e.total_spill_bytes * 100.0 / e.total_input_bytes > 20 THEN 1 ELSE 0 END
        + CASE WHEN e.avg_task_duration_ms > 0 AND e.avg_task_gc_ms * 100.0 / e.avg_task_duration_ms > 30 THEN 1 ELSE 0 END
        + CASE WHEN e.tasks_completed > 0 AND e.tasks_failed * 100.0 / e.tasks_completed > 10 THEN 1 ELSE 0 END
        + CASE WHEN e.median_task_duration_ms > 0 AND e.max_task_duration_ms / e.median_task_duration_ms > 5 THEN 1 ELSE 0 END
        + CASE WHEN UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(e.last_activity_ts) > 300 THEN 1 ELSE 0 END
        + CASE WHEN n.avg_cpu_pct > 90 THEN 1 ELSE 0 END
        + CASE WHEN n.avg_mem_pct > 95 THEN 1 ELSE 0 END
        + CASE WHEN n.avg_swap_pct > 5 THEN 1 ELSE 0 END
        + CASE WHEN n.avg_io_wait_pct > 20 THEN 1 ELSE 0 END
    ) <= 2 THEN 'WARNING'
    ELSE 'CRITICAL'
  END                                          AS struggle_level,

  -- ── primary struggle reason (most actionable signal) ──────────────────────
  CASE
    WHEN UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(e.last_activity_ts) > 300
      THEN 'STALLED: no task completions in 5+ minutes'
    WHEN e.tasks_completed > 0 AND e.tasks_failed * 100.0 / e.tasks_completed > 10
      THEN CONCAT('TASK_FAILURES: ', e.tasks_failed, '/', e.tasks_completed, ' failed')
    WHEN n.avg_mem_pct > 95
      THEN CONCAT('MEMORY_PRESSURE: ', ROUND(n.avg_mem_pct, 1), '% used, swap=', ROUND(n.avg_swap_pct, 1), '%')
    WHEN n.avg_cpu_pct > 90
      THEN CONCAT('CPU_SATURATED: ', ROUND(n.avg_cpu_pct, 1), '% across ', n.active_nodes, ' nodes')
    WHEN e.median_task_duration_ms > 0 AND e.max_task_duration_ms / e.median_task_duration_ms > 5
      THEN CONCAT('DATA_SKEW: max task ', ROUND(e.max_task_duration_ms/1000, 1), 's vs median ', ROUND(e.median_task_duration_ms/1000, 1), 's')
    WHEN e.total_input_bytes > 0 AND e.total_spill_bytes * 100.0 / e.total_input_bytes > 20
      THEN CONCAT('SPILL_STORM: ', ROUND(e.total_spill_bytes / 1073741824.0, 2), ' GB spilled (', ROUND(e.total_spill_bytes * 100.0 / e.total_input_bytes, 1), '% of input)')
    WHEN e.avg_task_duration_ms > 0 AND e.avg_task_gc_ms * 100.0 / e.avg_task_duration_ms > 30
      THEN CONCAT('GC_PRESSURE: ', ROUND(e.avg_task_gc_ms * 100.0 / e.avg_task_duration_ms, 1), '% of task time in GC')
    WHEN q.elapsed_seconds * 1000 > COALESCE(b.hist_p95_duration_ms, 999999999)
      THEN CONCAT('DURATION_ANOMALY: ', ROUND(q.elapsed_seconds/60.0, 1), 'min vs p95=', ROUND(b.hist_p95_duration_ms/60000.0, 1), 'min')
    WHEN n.avg_io_wait_pct > 20
      THEN CONCAT('IO_WAIT: ', ROUND(n.avg_io_wait_pct, 1), '% iowait')
  END                                          AS primary_struggle_reason,

  -- ── deep links ────────────────────────────────────────────────────────────
  CONCAT('https://', resource_attrs.workspace_url,
    '/sql/history?query_id=', q.statement_id)  AS link_query_history

FROM running_queries q
LEFT JOIN child_evidence e   ON q.cluster_id = e.cluster_id
LEFT JOIN node_health n      ON q.cluster_id = n.cluster_id
LEFT JOIN baselines b        ON q.cluster_id = b.cluster_id
LEFT JOIN cluster_config c   ON q.cluster_id = c.cluster_id AND c.rn = 1
LEFT JOIN LATERAL (
  SELECT FIRST(resource.attributes:"databricks.workspace.url"::STRING) AS workspace_url
  FROM ${catalog}.${schema}.otel_spans
  WHERE resource.attributes:"databricks.cluster.id"::STRING = q.cluster_id
    AND date >= CURRENT_DATE()
  LIMIT 1
) resource_attrs;


-- =============================================================================
-- Example queries — zero joins, single scan
-- =============================================================================

/*
-- What's struggling right now? (dashboard / alerting query)
SELECT statement_id, cluster_name, elapsed_seconds, struggle_level,
       struggle_score, primary_struggle_reason,
       tasks_completed, tasks_failed, stages_completed,
       avg_cpu_pct, avg_mem_pct,
       link_query_history
FROM gold_query_health_live
WHERE struggle_level IN ('WARNING', 'CRITICAL')
ORDER BY struggle_score DESC;

-- Critical queries: need attention NOW
SELECT statement_preview, cluster_name, worker_node_type,
       ROUND(elapsed_seconds / 60.0, 1) AS minutes_running,
       primary_struggle_reason,
       sig_stalled, sig_task_failures, sig_node_cpu_saturated,
       sig_data_skew, sig_spill_storm,
       link_query_history
FROM gold_query_health_live
WHERE struggle_level = 'CRITICAL';

-- Stalled queries (nothing happening)
SELECT statement_preview, cluster_name,
       ROUND(elapsed_seconds / 60.0, 1)           AS minutes_running,
       ROUND(seconds_since_last_activity / 60.0, 1) AS minutes_since_activity,
       tasks_completed, stages_completed
FROM gold_query_health_live
WHERE sig_stalled;

-- Top 10 most expensive queries this week
SELECT sql_description, duration_ms, estimated_cost_usd, dbus_consumed,
       worker_node_type, worker_count, total_spill_disk_bytes,
       link_sql_spark_ui, link_query_history
FROM gold_query_performance
WHERE date >= current_date() - INTERVAL 7 DAYS
ORDER BY estimated_cost_usd DESC NULLS LAST
LIMIT 10;

-- Queries that sat in queue > 60s (job orchestration overhead)
SELECT sql_description, queue_duration_s, setup_duration_s, duration_ms,
       job_name, run_trigger_type, cluster_name, link_job_run
FROM gold_query_performance
WHERE queue_duration_s > 60
  AND date >= current_date() - INTERVAL 7 DAYS;

-- Tasks bottlenecked by infrastructure (not data skew)
SELECT task_id, executor_id, duration_ms, infra_bottleneck,
       node_cpu_user_pct + node_cpu_system_pct AS node_cpu_total,
       node_mem_used_pct, gc_pct,
       worker_node_type, stage_name, link_stage_spark_ui
FROM gold_task_analysis
WHERE infra_bottleneck IS NOT NULL
  AND infra_bottleneck != 'DATA_SKEW'
  AND date = current_date();

-- Idle clusters burning money
SELECT cluster_name, hour, cost_usd, efficiency_rating,
       cpu_utilization_pct, active_node_count, worker_node_type,
       link_cluster_config
FROM gold_cluster_efficiency
WHERE is_idle
  AND cost_usd > 0
  AND date >= current_date() - INTERVAL 7 DAYS
ORDER BY cost_usd DESC;

-- Right-sizing: clusters consistently under 20% CPU
SELECT cluster_id, cluster_name, worker_node_type, worker_count,
       AVG(cpu_utilization_pct) AS avg_cpu,
       SUM(cost_usd)           AS total_cost,
       COUNT(*)                AS hours_observed
FROM gold_cluster_efficiency
WHERE date >= current_date() - INTERVAL 7 DAYS
  AND NOT is_idle
GROUP BY ALL
HAVING AVG(cpu_utilization_pct) < 20
ORDER BY total_cost DESC;
*/
