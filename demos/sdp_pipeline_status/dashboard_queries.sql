-- Replace the service names and table names with the values printed by
-- `run_demo.py`. If your OTEL sink tables are not `my_catalog.otel.otel_logs` and
-- `my_catalog.otel.otel_metrics`, replace those FQNs below.
--
-- This dashboard is intentionally runtime-focused:
-- 1. Per-stream throughput in bytes/sec
-- 2. Two runtime latencies per stream: batch time and orchestration overhead
-- 3. Per-stream backlog bytes in the summary table

-- Query 1: Stream pressure summary
WITH latest_metric_points AS (
  SELECT
    name,
    resource.attributes['service.name'] AS service_name,
    coalesce(gauge.attributes['sdp.flow.name'], `sum`.attributes['sdp.flow.name'], histogram.attributes['sdp.flow.name']) AS flow_name,
    coalesce(cast(gauge.value AS DOUBLE), cast(`sum`.value AS DOUBLE), cast(histogram.sum AS DOUBLE)) AS metric_value,
    coalesce(gauge.time_unix_nano, `sum`.time_unix_nano, histogram.time_unix_nano) AS ts,
    row_number() OVER (
      PARTITION BY resource.attributes['service.name'], name
      ORDER BY coalesce(gauge.time_unix_nano, `sum`.time_unix_nano, histogram.time_unix_nano) DESC
    ) AS rn
  FROM my_catalog.otel.otel_metrics
  WHERE resource.attributes['service.name'] IN (
    'upstream-service-name',
    'downstream-service-name'
  )
    AND name IN (
      'sdp.flow.output_rows',
      'sdp.flow.duration_ms',
      'sdp.flow.backlog_bytes',
      'spark.streaming.batch_duration',
      'spark.streaming.processed_rows_per_second'
    )
),
stream_metrics AS (
  SELECT
    service_name,
    max(CASE WHEN name = 'sdp.flow.output_rows' AND rn = 1 THEN metric_value END) AS output_rows,
    max(CASE WHEN name = 'sdp.flow.duration_ms' AND rn = 1 THEN metric_value END) AS flow_duration_ms,
    max(CASE WHEN name = 'sdp.flow.backlog_bytes' AND rn = 1 THEN metric_value END) AS backlog_bytes,
    max(CASE WHEN name = 'spark.streaming.batch_duration' AND rn = 1 THEN metric_value END) AS batch_duration_ms,
    max(CASE WHEN name = 'spark.streaming.processed_rows_per_second' AND rn = 1 THEN metric_value END) AS processed_rows_per_second
  FROM latest_metric_points
  GROUP BY service_name
),
row_size_estimates AS (
  SELECT
    'upstream-service-name' AS service_name,
    avg(length(to_json(named_struct(
      'id', id,
      'event_ts', event_ts,
      'ingest_ts', ingest_ts,
      'processed_ts', processed_ts,
      'payload', payload
    )))) AS avg_row_bytes
  FROM my_catalog.otel_pytester.upstream_table_name

  UNION ALL

  SELECT
    'downstream-service-name' AS service_name,
    avg(length(to_json(named_struct(
      'id', id,
      'event_ts', event_ts,
      'ingest_ts', ingest_ts,
      'processed_ts', processed_ts,
      'payload', payload,
      'event_to_ingest_seconds', event_to_ingest_seconds,
      'event_to_processed_seconds', event_to_processed_seconds,
      'pipeline_status', pipeline_status,
      'upstream_table', upstream_table
    )))) AS avg_row_bytes
  FROM my_catalog.otel_pytester.downstream_table_name
)
SELECT
  CASE
    WHEN m.service_name = 'upstream-service-name' THEN 'Stream 1'
    ELSE 'Stream 2'
  END AS stream,
  CASE
    WHEN m.service_name = 'upstream-service-name' THEN 'ingest -> bronze'
    ELSE 'bronze -> enriched'
  END AS stage,
  round(coalesce(m.output_rows, 0) * coalesce(s.avg_row_bytes, 0), 1) AS bytes_per_batch,
  round(
    CASE
      WHEN m.batch_duration_ms > 0 THEN (m.output_rows * s.avg_row_bytes * 1000.0) / m.batch_duration_ms
    END,
    1
  ) AS throughput_bps,
  round(coalesce(m.backlog_bytes, 0), 1) AS backlog_bytes,
  round(m.batch_duration_ms, 1) AS batch_ms,
  round(greatest(coalesce(m.flow_duration_ms, 0) - coalesce(m.batch_duration_ms, 0), 0), 1) AS orchestration_ms,
  round(m.flow_duration_ms, 1) AS flow_ms
FROM stream_metrics m
LEFT JOIN row_size_estimates s USING (service_name)
ORDER BY stream;

-- Query 2: Runtime latencies by stream
WITH latest_metric_points AS (
  SELECT
    resource.attributes['service.name'] AS service_name,
    name,
    coalesce(cast(gauge.value AS DOUBLE), cast(`sum`.value AS DOUBLE), cast(histogram.sum AS DOUBLE)) AS metric_value,
    coalesce(gauge.time_unix_nano, `sum`.time_unix_nano, histogram.time_unix_nano) AS ts,
    row_number() OVER (
      PARTITION BY resource.attributes['service.name'], name
      ORDER BY coalesce(gauge.time_unix_nano, `sum`.time_unix_nano, histogram.time_unix_nano) DESC
    ) AS rn
  FROM my_catalog.otel.otel_metrics
  WHERE resource.attributes['service.name'] IN (
    'upstream-service-name',
    'downstream-service-name'
  )
    AND name IN (
      'sdp.flow.duration_ms',
      'spark.streaming.batch_duration'
    )
),
stream_metrics AS (
  SELECT
    service_name,
    max(CASE WHEN name = 'spark.streaming.batch_duration' AND rn = 1 THEN metric_value END) AS batch_ms,
    max(CASE WHEN name = 'sdp.flow.duration_ms' AND rn = 1 THEN metric_value END) AS flow_ms
  FROM latest_metric_points
  GROUP BY service_name
)
SELECT
  CASE
    WHEN service_name = 'upstream-service-name' THEN 'Stream 1'
    ELSE 'Stream 2'
  END AS stream,
  'batch' AS latency_type,
  round(batch_ms / 1000.0, 3) AS seconds,
  1 AS sort_order
FROM stream_metrics
UNION ALL
SELECT
  CASE
    WHEN service_name = 'upstream-service-name' THEN 'Stream 1'
    ELSE 'Stream 2'
  END AS stream,
  'orchestration' AS latency_type,
  round(greatest(coalesce(flow_ms, 0) - coalesce(batch_ms, 0), 0) / 1000.0, 3) AS seconds,
  2 AS sort_order
FROM stream_metrics
ORDER BY stream, sort_order;
