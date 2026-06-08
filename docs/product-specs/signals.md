# Product Spec: Telemetry Signals

## Traces

Span hierarchy: `SQL Execution → Job → Stage → Task`

- SQL spans capture query text, physical plan hash, duration
- Job spans link to parent SQL execution
- Stage spans include shuffle/task counts
- Task spans (driver or executor) include shuffle bytes, GC time, spill metrics

## Metrics

Recorded at job, stage, and task granularity:
- Job duration histograms (by result: succeeded/failed)
- Stage-level: shuffle read/write bytes, task counts, input/output records
- Task-level: per-task shuffle, memory, GC metrics
- Host-level (optional): CPU, memory, disk I/O, network, load average from /proc
- Codahale bridge: existing Spark Codahale metrics forwarded to OTel

## Logs

- Application lifecycle: start, end (with exit code)
- Executor lifecycle: added, removed (with reason)
- Task completion: per-task log with full metrics attributes
- Catalog DDL: table/database create/drop/alter events
- Log4j forwarding: WARN+ Spark framework logs from driver, plus executors when forwarding is enabled (`spark.otel.log.forwarding.enabled=true` or `spark.otel.executor.transport=direct`)
- Structured Streaming: batch progress, micro-batch metrics
- JVM diagnostics (optional): thread dumps, heap histograms

## Resource attributes

Base attributes on all signals:
- `service.name`, `spark.app.name`, `spark.app.id`
- Custom attributes via `spark.otel.resource.attributes.*`

Databricks-specific (auto-detected):
- `databricks.workspace.id`, `databricks.cluster.id`, `databricks.compute.type`
- `databricks.job.id`, `databricks.job.run.id`, `databricks.job.run.task.id`, `databricks.job.task.key`
- `databricks.notebook.path`
- `cloud.region`, `cloud.provider`
