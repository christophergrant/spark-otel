# Unified Observability Model

This model replaces the split normalized/gold demo surface with one schema and one Genie room.

## Layers

- Bronze: raw ZeroBus OTLP tables only
  - `otel_spans`
  - `otel_logs`
  - `otel_metrics`
- Silver: simple entity tables
  - `silver_queries` (materialized view)
  - `silver_jobs` (materialized view)
  - `silver_stages` (materialized view)
  - `silver_tasks` (streaming table)
  - `silver_sdp_event_log` (streaming table)
  - `silver_streaming_query_progress` (streaming table)
- Gold: opinionated rollups
  - `gold_query_optimization` (view)
  - `gold_failure_rca` (view)

## Metadata contract

Where the source data allows it, silver and gold tables use Databricks system-table-style metadata names and ordering:

1. `event_date`
2. `start_time` and `end_time`, or `event_time` for log-style tables
3. `workspace_id`, `workspace_url`
4. `job_id`, `run_id`
5. `cluster_id`, `cluster_name`, `compute_type`
6. `job_name`, `job_creator`, `job_trigger_type`, `run_result_state`, `run_trigger_type` when system tables can supply them
7. `service_name`, `app_id`, `app_name`
8. `trace_id`, `span_id`, `parent_span_id`
9. entity ids and names such as `sql_execution_id`, `spark_job_id`, `stage_id`, `task_id`, `pipeline_id`, `update_id`, `streaming_query_id`
10. status columns
11. metrics and drilldown payloads

This keeps the common Databricks identifiers up front, and pushes telemetry-specific fields after the standard platform metadata.

## Intent by table

### `silver_queries`

One row per root Spark SQL span or Spark Connect RPC. This is the main root-level entity table for classic, connect, and serverless.
It remains a materialized view because it rolls up multiple telemetry sources and does not fit safe stream-stream join semantics.

### `silver_jobs`, `silver_stages`, `silver_tasks`

Simple Spark execution hierarchy tables for classic compute. They keep Databricks metadata names, but preserve Spark-native ids as `spark_job_id`, `stage_id`, and `task_id`.
`silver_tasks` is a streaming table because it is a direct append-oriented projection from bronze logs. `silver_jobs` and `silver_stages` remain materialized views because they require multi-source keyed rollups over spans and tasks.

### `silver_sdp_event_log`

Raw SDP event log records with standardized pipeline metadata columns and JSON payload preservation. This is a streaming table over bronze logs.

### `silver_streaming_query_progress`

Unified progress table for:

- structured streaming `streaming.query.progress` logs
- SDP `sdp.flow.progress` span events

The shared columns are kept stable. Dynamic details stay in `progress_json`.
This is a streaming table because both inputs are append-oriented telemetry feeds.

### `gold_query_optimization`

View over silver entities for query-level optimization summary with spill, shuffle, skew, and GC context.

### `gold_failure_rca`

View over silver entities for failure-family rollups across failed queries, failed Spark jobs without query roots, and SDP event-log failures.

## Known gaps

- `run_id` is still often null in current bronze telemetry. Use `job_id`, `trace_id`, `cluster_id`, and time windows together for correlation.
- `statement_id`, `warehouse_id`, result-cache flags, and other full `system.query.history` metadata are not emitted by bronze today, so they are not standardized into silver.
- Standard job metadata columns such as `job_name`, `job_creator`, `job_trigger_type`, `run_result_state`, and `run_trigger_type` are kept in the schema, but they are null in the current incremental materialized views unless bronze emits them directly.
- Billing-derived cost fields and cluster-hardware enrichments are intentionally not part of the incremental materialized views because the supporting system tables are not incrementalizable inputs for materialized-view refresh.
- Gold is intentionally modeled as views rather than materialized views because Databricks does not incrementally materialize the deployed gold-over-silver pattern in this workspace. If persisted incremental gold is needed later, silver should move to streaming tables first.
- Not every silver dataset can be a streaming table. `silver_queries`, `silver_jobs`, and `silver_stages` currently rely on keyed multi-source rollups that do not fit Databricks' safe stream-stream join requirements without introducing watermark and time-bound logic that would distort the telemetry model.
- `silver_streaming_query_progress` keeps dynamic phase timings and per-source details in `progress_json` instead of exploding every possible `spark.streaming.duration.*` or `spark.streaming.source.*` key into fixed columns.
- SDP progress rows only carry the progress checkpoint metrics emitted today: output rows, backlog bytes, and backlog files. They do not expose a richer typed schema than the source currently provides.
- `silver_sdp_event_log` keeps event-specific nested payloads in `details_json`. Not every event type has a stable typed column set.
- Streaming termination and exception events are not yet modeled as their own silver table. The current unified streaming table is progress-focused by design.
- Node-level host metrics are not promoted into silver. Those remain available through raw metrics or future dedicated rollups.
- Serverless and Connect still do not expose the classic Spark job-stage-task hierarchy. `silver_queries` is the authoritative root-level entity there.
