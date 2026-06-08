# Telemetry Reference

Complete catalog of every span, log, metric, and attribute emitted by spark-otel across all compute modes.

## Compute modes

| Mode | Instrumentation | Description |
|------|----------------|-------------|
| **Classic** | JVM listener + Python SDK | Full Spark event hierarchy from driver SparkListener |
| **Connect** | Python gRPC interceptor | Intercepts Spark Connect RPCs client-side |
| **Serverless** | Python gRPC interceptor | Same as Connect (serverless runs Connect protocol) |
| **SDP** | Python event hook | Hooks into SDP pipeline lifecycle events |
| **Streaming** | Python StreamingQueryListener | Captures Structured Streaming batch progress |

---

## 1. JVM Listener (Classic compute)

### 1.1 Traces — Span hierarchy

```
spark.sql                          ← SQL execution
  └─ spark.job                     ← Spark job
       └─ spark.stage              ← Stage within job
            └─ spark.task {id}     ← Individual task (if task spans enabled)
```

#### `spark.sql` span

| Attribute | Type | Description |
|-----------|------|-------------|
| `spark.sql.id` | String | SQL execution ID |
| `spark.sql.description` | String | SQL description |
| `spark.sql.plan` | String | Physical plan text |
| `spark.sql.status` | String | Success/failure |
| `spark.sql.duration_ms` | Long | Total duration |
| `spark.plan.statistics.output_rows` | Long | Planned output row count |
| `spark.plan.statistics.output_bytes` | Long | Planned output bytes |
| `spark.photon.enabled` | Boolean | Whether Photon was used |
| `spark.delta.detection` | String | `"delta"`, `"non_delta"`, or `"mixed"` |
| `spark.delta.table.count` | Long | Number of Delta tables scanned |
| `spark.sql.error` | String | Error message (on failure) |

Config: `spark.otel.traces.enabled` (default: `true`)

#### `spark.job` span

| Attribute | Type | Description |
|-----------|------|-------------|
| `spark.job.id` | Long | Spark job ID |
| `spark.job.stage_count` | Integer | Number of stages |
| `spark.job.status` | String | Result status |
| `spark.job.result` | String | Success/failure reason |
| `spark.job.duration_ms` | Long | Total duration |
| `spark.job.completion_time_ms` | Long | Completion timestamp |

#### `spark.stage` span

| Attribute | Type | Description |
|-----------|------|-------------|
| `spark.stage.id` | Long | Stage ID |
| `spark.stage.attempt.id` | Long | Stage attempt number |
| `spark.stage.stage_type` | String | `"ShuffleMapStage"` or `"ResultStage"` |
| `spark.stage.task_count` | Integer | Number of tasks |
| `spark.stage.completion_time_ms` | Long | Completion timestamp |
| `spark.stage.submitter_job_ids` | String | Comma-joined job IDs |
| `spark.stage.status` | String | Success/failure |
| `spark.stage.failure_reason` | String | Failure reason (on failure) |
| `spark.stage.executor_cpu_time_ms` | Long | Total executor CPU time |
| `spark.stage.executor_deserialize_time_ms` | Long | Deserialization time |
| `spark.stage.executor_run_time_ms` | Long | Executor run time |
| `spark.stage.executor_deserialize_cpu_time_ms` | Long | Deserialization CPU time |
| `spark.stage.result_serialization_time_ms` | Long | Result serialization time |
| `spark.stage.jvm_gc_time_ms` | Long | JVM GC time |
| `spark.stage.result_size_bytes` | Long | Result size |
| `spark.stage.disk_bytes_spilled` | Long | Disk spill |
| `spark.stage.memory_bytes_spilled` | Long | Memory spill |
| `spark.stage.peak_execution_memory` | Long | Peak execution memory |
| `spark.stage.shuffle.read.bytes` | Long | Shuffle read bytes |
| `spark.stage.shuffle.write.bytes` | Long | Shuffle write bytes |
| `spark.stage.input.bytes` | Long | Input bytes read |
| `spark.stage.output.bytes` | Long | Output bytes written |
| `spark.stage.shuffle.read.wait_time_ms` | Long | Shuffle read wait |
| `spark.stage.shuffle.remote.bytes_read` | Long | Remote shuffle bytes |
| `spark.stage.shuffle.local.bytes_read` | Long | Local shuffle bytes |

#### `spark.task {id}` span (executor-side)

Controlled by: `spark.otel.executor.spans.enabled` (default: `false`)

| Attribute | Type | Description |
|-----------|------|-------------|
| `spark.stage.id` | Long | Parent stage ID |
| `spark.partition.id` | Integer | Partition number |
| `spark.task.attempt.id` | Long | Task attempt ID |
| `spark.executor.id` | String | Executor ID |
| `spark.task.shuffle.read.bytes` | Long | Shuffle read bytes |
| `spark.task.shuffle.write.bytes` | Long | Shuffle write bytes |
| `spark.task.input.bytes` | Long | Input bytes |
| `spark.task.output.bytes` | Long | Output bytes |
| `spark.task.disk_bytes_spilled` | Long | Disk spill |
| `spark.task.memory_bytes_spilled` | Long | Memory spill |
| `spark.task.jvm_gc_time_ms` | Long | GC time |
| `spark.task.peak_execution_memory` | Long | Peak memory |
| `spark.task.shuffle.read.records` | Long | Shuffle read records |
| `spark.task.shuffle.write.records` | Long | Shuffle write records |
| `spark.task.shuffle.fetch_wait_time_ms` | Long | Shuffle fetch wait |
| `spark.task.shuffle.remote.bytes_read` | Long | Remote shuffle bytes |
| `spark.task.shuffle.local.bytes_read` | Long | Local shuffle bytes |
| `exception.type` | String | Exception class (on failure) |
| `exception.message` | String | Exception message (on failure) |
| `exception.stacktrace` | String | Stack trace, max 8192 chars (on failure) |

Additional config:
- `spark.otel.executor.transport`: `"driver_rpc"` (default) or `"direct"`
- `spark.otel.executor.rpc.omit.zeros`: `true` (default) — omits zero-value metrics in RPC

### 1.2 Task log records

Task completion is always emitted as log records (the default path). Controlled by `spark.otel.task.mode`:

| Mode | Behavior |
|------|----------|
| `logs` (default) | Log record per task with metrics |
| `hybrid` | Logs + spans for outlier tasks (adaptive sampling) |
| `full` | Span for every task |

**Log body:** `Task {taskId} {completed|failed} on stage {stageId}.{stageAttemptId}`

**Severity:** INFO (completed), ERROR (failed)

| Attribute | Type | Description |
|-----------|------|-------------|
| `spark.task.id` | Long | Task ID |
| `spark.stage.id` | Long | Stage ID |
| `spark.stage.attempt.id` | Long | Stage attempt |
| `spark.executor.id` | String | Executor ID |
| `spark.task.host` | String | Host the task ran on |
| `spark.task.duration_ms` | Long | Task duration |
| `spark.task.failed` | Boolean | Whether the task failed |
| `spark.task.speculative` | Boolean | Speculative execution (gated) |
| `spark.task.killed` | Boolean | Whether the task was killed |
| `spark.task.preempted` | Boolean | Preemption detected |
| `spark.task.preemption_reason` | String | Preemption reason, max 512 chars |
| *(all task metric attributes from span table above)* | | |

Config:
- `spark.otel.task.logs.sampling.rate` (default: `1.0`) — failed tasks always emitted regardless
- `spark.otel.task.scheduling.diagnostics.enabled` (default: `false`) — enables speculative/preemption attributes

Hybrid mode sampling config:
- `spark.otel.task.sampling.rate` (default: `0.01`)
- `spark.otel.task.sampling.firstN` (default: `3`)
- `spark.otel.task.maxSpansPerStage` (default: `100`)

### 1.3 Lifecycle log records

| Event | Body pattern | Severity |
|-------|-------------|----------|
| Application start | `Spark application started: {appId}` | INFO |
| Application end | `Spark application ended: {appId}` | INFO |
| Job start | `Job {jobId} started` | INFO |
| Job end (success) | `Job {jobId} completed` | INFO |
| Job end (failure) | `Job {jobId} failed: {reason}` | ERROR |
| Stage submitted | `Stage {stageId} submitted` | INFO |
| Stage completed | `Stage {stageId} completed` | INFO |
| Stage failed | `Stage {stageId} failed: {reason}` | ERROR |
| SQL query success | `SQL query {id} succeeded` | INFO |
| SQL query failure | `SQL query {id} failed: {error}` | ERROR |

### 1.4 DataFrame.observe() forwarding

When `DataFrame.observe()` is used, the JVM listener captures the observed metrics and emits them as log records.

| Attribute | Type | Description |
|-----------|------|-------------|
| `spark.observe.name` | String | Observation name |
| `spark.observe.{metric_name}` | varies | Each observed metric as an attribute |

### 1.5 Structured Streaming (JVM)

Controlled by: `spark.otel.streaming.enabled` (default: `true`)

**Log events:**

| Event name | Trigger |
|-----------|---------|
| `streaming.query.started` | QueryStartedEvent |
| `streaming.query.progress` | QueryProgressEvent |
| `streaming.query.idle` | QueryIdleEvent |
| `streaming.query.terminated` | QueryTerminatedEvent |

**Progress attributes:**

| Attribute | Type | Description |
|-----------|------|-------------|
| `spark.streaming.query.id` | String | Query UUID |
| `spark.streaming.query.run_id` | Long | Run ID |
| `spark.streaming.query.name` | String | Query name |
| `spark.streaming.batch_id` | Long | Micro-batch ID |
| `spark.streaming.batch_duration_ms` | Long | Batch duration |
| `spark.streaming.input_rows_per_second` | Double | Input rate |
| `spark.streaming.processed_rows_per_second` | Double | Processing rate |
| `spark.streaming.num_input_rows` | Long | Rows in batch |
| `spark.streaming.duration.{phase}_ms` | Long | Per-phase timing (snake_case) |
| `spark.streaming.watermark` | Long | Watermark (Unix ms) |
| `spark.streaming.state.operator_count` | Integer | Number of state operators |
| `spark.streaming.state.total_memory_bytes` | Long | State memory usage |
| `spark.streaming.state.total_rows` | Long | Total state rows |
| `spark.streaming.source.{idx}.description` | String | Source description |
| `spark.streaming.source.{idx}.num_input_rows` | Long | Source row count |
| `spark.streaming.source.{idx}.input_rows_per_second` | Double | Source rate |
| `spark.streaming.sink.description` | String | Sink description |
| `spark.streaming.sink.num_output_rows` | Long | Sink output rows |
| `spark.streaming.exception` | String | Exception on termination |
| `spark.streaming.error_class` | String | Error class on termination |

**Streaming metrics (JVM):**

| Metric | Type | Attributes |
|--------|------|------------|
| `spark.streaming.input_rows_per_second` | Gauge | query.id, query.run_id, query.name |
| `spark.streaming.processed_rows_per_second` | Gauge | query.id, query.run_id, query.name |
| `spark.streaming.batch_duration` | Histogram | query.id, query.run_id, query.name |
| `spark.streaming.state.memory_used` | Gauge | query.id |
| `spark.streaming.state.rows_total` | Gauge | query.id |
| `spark.streaming.state.rows_updated` | Counter | query.id |
| `spark.streaming.state.rows_dropped_by_watermark` | Counter | query.id |
| `spark.streaming.watermark_delay` | Gauge | query.id |
| `spark.streaming.source.input_rows_per_second` | Gauge | query.id, source.description |
| `spark.streaming.source.input_rows` | Counter | query.id, source.description |
| `spark.streaming.source.offset_lag` | Gauge | query.id, source.description |
| `spark.streaming.sink.output_rows` | Counter | query.id |

### 1.6 Spark Connect instrumentation (JVM)

gRPC interceptor on `ExecutePlan` / `ReattachExecute`:

**Span name:** `spark.connect.{methodName}`

| Attribute | Type | Description |
|-----------|------|-------------|
| `rpc.method` | String | gRPC method name |
| `spark.connect.operation_id` | String | Operation ID |
| `spark.connect.session_id` | String | Session ID |
| `spark.connect.tags` | String | Comma-joined tags |
| `spark.connect.duration_ms` | Long | RPC duration |
| `spark.connect.response_count` | Integer | Response message count |
| `spark.connect.total_rows` | Long | Rows from Arrow batches |
| `spark.connect.server_session_id` | String | Server session ID |
| `spark.connect.error` | String | Error on failure |

**Metric:** `spark.connect.query.duration` (Histogram, ms) — attributes: `operation_id`, `rpc.method`

### 1.7 Host metrics

Controlled by: `spark.otel.host.enabled` (default: `false`)

All host metrics carry attributes: `spark.executor.id`, `host.name`

#### CPU
| Metric | Type |
|--------|------|
| `spark.host.cpu.usage_percent` | Gauge |
| `spark.host.cpu.load_average` | Gauge |

#### Memory
| Metric | Type |
|--------|------|
| `spark.host.memory.total_bytes` | Gauge |
| `spark.host.memory.free_bytes` | Gauge |
| `spark.host.memory.used_bytes` | Gauge |
| `spark.host.swap.total_bytes` | Gauge |
| `spark.host.swap.free_bytes` | Gauge |
| `spark.host.swap.used_bytes` | Gauge |

#### Disk I/O (per device — additional attribute: `device`)
| Metric | Type |
|--------|------|
| `spark.host.disk.read.bytes` | Counter |
| `spark.host.disk.write.bytes` | Counter |
| `spark.host.disk.read.operations` | Counter |
| `spark.host.disk.write.operations` | Counter |
| `spark.host.disk.io_time_ms` | Gauge |
| `spark.host.disk.weighted_io_time_ms` | Gauge |

Config: `spark.otel.host.disk.devices` — comma-separated device filter

#### Network (per interface — additional attribute: `interface`)
| Metric | Type |
|--------|------|
| `spark.host.network.receive.bytes` | Counter |
| `spark.host.network.transmit.bytes` | Counter |
| `spark.host.network.receive.packets` | Counter |
| `spark.host.network.transmit.packets` | Counter |
| `spark.host.network.receive.errors` | Counter |
| `spark.host.network.transmit.errors` | Counter |

Config: `spark.otel.host.net.interfaces` — comma-separated interface filter

#### TCP / PSI (extended metrics)

Controlled by: `spark.otel.host.executor.extended.metrics.enabled` (default: `false`)

| Metric | Type |
|--------|------|
| `spark.host.tcp.connections.established` | Gauge |
| `spark.host.tcp.connections.time_wait` | Gauge |
| `spark.host.tcp.retransmit.segments` | Counter |
| `spark.host.tcp.failed.connection.attempts` | Counter |
| `spark.host.psi.cpu.some.percent` | Gauge |
| `spark.host.psi.memory.some.percent` | Gauge |
| `spark.host.psi.memory.full.percent` | Gauge |
| `spark.host.psi.io.some.percent` | Gauge |
| `spark.host.psi.io.full.percent` | Gauge |

Config: `spark.otel.host.interval` (default: `15` seconds)

#### Shuffle-service process (worker-side, when available)

Controlled by: `spark.otel.host.shuffle.service.enabled` (default: `false`)

These metrics are emitted only on classic worker nodes when spark-otel can resolve the worker-side shuffle-service process from `/proc`. On Databricks classic, this is the worker daemon JVM hosting the shuffle service, not the executor JVM.

All shuffle-service process metrics carry attributes: `host.name`, `process.pid`, `spark.shuffle.service.process.class`

Default small set:

| Metric | Type |
|--------|------|
| `spark.host.shuffle_service.cpu.utilization_percent` | Gauge |
| `spark.host.shuffle_service.memory.rss` | Gauge |
| `spark.host.shuffle_service.io.read.bytes_per_second` | Gauge |
| `spark.host.shuffle_service.io.write.bytes_per_second` | Gauge |
| `spark.host.shuffle_service.threads` | Gauge |
| `spark.host.shuffle_service.fds.open` | Gauge |

Detailed metrics are controlled by: `spark.otel.host.shuffle.service.detailed.enabled` (default: `false`)

| Metric | Type |
|--------|------|
| `spark.host.shuffle_service.memory.virtual` | Gauge |
| `spark.host.shuffle_service.io.read.bytes` | Counter |
| `spark.host.shuffle_service.io.write.bytes` | Counter |
| `spark.host.shuffle_service.io.read.chars` | Counter |
| `spark.host.shuffle_service.io.write.chars` | Counter |
| `spark.host.shuffle_service.io.read.syscalls` | Counter |
| `spark.host.shuffle_service.io.write.syscalls` | Counter |
| `spark.host.shuffle_service.context_switches.voluntary` | Counter |
| `spark.host.shuffle_service.context_switches.nonvoluntary` | Counter |
| `spark.host.shuffle_service.faults.minor` | Counter |
| `spark.host.shuffle_service.faults.major` | Counter |

### 1.8 JVM diagnostics

Controlled by: `spark.otel.diag.enabled` (default: `false`)

#### Thread dumps
- **Event name:** `spark.jvm.thread_dump`
- **Body:** Formatted thread dump with stack traces
- **Attributes:** `jvm.thread.count` (Integer)
- Config: `spark.otel.diag.threadDump.enabled` (default: `true`), `spark.otel.diag.threadDump.maxChars` (default: `262144`), `spark.otel.diag.threadDump.includeInternal` (default: `false`)

#### Heap histograms
- **Event name:** `spark.jvm.heap_histogram`
- **Body:** Top N classes by heap usage
- **Attributes:** `spark.jvm.heap_histogram.top_n`, `spark.jvm.heap_histogram.total_bytes`, `spark.jvm.heap_histogram.total_instances`, `spark.jvm.heap_histogram.total_classes`
- Config: `spark.otel.diag.heapHisto.enabled` (default: `true`), `spark.otel.diag.heapHisto.topN` (default: `50`), `spark.otel.diag.heapHisto.live` (default: `true`)

Collection interval: `spark.otel.diag.interval` (default: `120` seconds)

### 1.9 Framework log forwarding

Controlled by: `spark.otel.logs.enabled` (default: `true`)

Captures Spark Log4j2 events at `WARN` level and above as OTLP log records.

| Attribute | Type | Description |
|-----------|------|-------------|
| `log.logger` | String | Logger name |
| `log.level` | String | Log level |
| `thread.name` | String | Thread name |
| `exception.type` | String | Exception class (if present) |
| `exception.message` | String | Exception message (if present) |
| `exception.stacktrace` | String | Stack trace, max 8192 chars (if present) |

Config: `spark.otel.log.level` (default: `"WARN"`), `spark.otel.log.forwarding.enabled` (default: `false`) for executor-side forwarding

### 1.10 Debug / health metrics

Controlled by: `spark.otel.debug.metrics.enabled` (default: `false`)

| Metric | Type | Attributes |
|--------|------|------------|
| `otel.debug.event.listener.received` | Counter | `spark.app.id`, `event.type` |
| `otel.debug.telemetry.exported` | Counter | `signal.type` |
| `otel.debug.executor.rpc.sent` | Counter | `rpc.method` |
| `otel.debug.executor.rpc.bytes` | Histogram | `rpc.method` |

---

## 2. Python SDK

### 2.1 Auto-instrumentation (`instrument()`)

Works on: Classic, Connect, Serverless

Monkey-patches SparkSession, DataFrame, DataFrameWriter, and DataFrameWriterV2 to create spans and propagate trace context.

**Span: `spark.sql`**
| Attribute | Type | Description |
|-----------|------|-------------|
| `db.query.text` | String | SQL query string |

**Span: `spark.{action}`** — no additional attributes

Actions patched on DataFrame:
`collect`, `count`, `first`, `head`, `take`, `tail`, `toPandas`, `toArrow`, `toLocalIterator`, `show`, `foreach`, `foreachPartition`, `isEmpty`, `approxQuantile`, `corr`, `cov`

**Span: `spark.write.{action}`** — no additional attributes

Actions patched on DataFrameWriter:
`save`, `saveAsTable`, `insertInto`, `csv`, `json`, `parquet`, `orc`, `text`, `xml`, `excel`, `jdbc`

Actions patched on DataFrameWriterV2:
`create`, `replace`, `createOrReplace`, `append`, `overwrite`, `overwritePartitions`

When `delta.tables` is importable, `instrument()` also patches Delta Lake Python execution APIs.

**Span: `delta.{operation}`**

| Attribute | Type | Description |
|-----------|------|-------------|
| `db.system.name` | String | Always `delta_lake` |
| `db.operation.name` | String | Delta operation, e.g. `delete`, `merge`, `table.create`, `optimize.compaction` |
| `delta.operation` | String | Same operation value for Delta-specific filtering |
| `delta.api.class` | String | Delta Python API class |
| `delta.api.method` | String | Delta Python API method |

Immediate DeltaTable operations emit spans such as `delta.delete`, `delta.update`, `delta.vacuum`, `delta.history`, and `delta.restore_to_version`. Builder executions emit `delta.merge`, `delta.table.create`, `delta.table.replace`, `delta.optimize.compaction`, and `delta.optimize.zorder`.

Trace context propagated to JVM via `session.addTag("traceparent:00-{traceId}-{spanId}-{flags}")`.

Config: `create_spans=True` parameter on `instrument()`

### 2.2 Log export (`configure_log_export()`)

Works on: Classic, Connect, Serverless, SDP

Attaches an OTel `LoggingHandler` to Python's `logging` module. All log records at or above `level` are exported as OTLP log records.

Config parameters:
- `logger_name`: Python logger to attach to (`None` = root)
- `level`: Minimum log level (default: `logging.INFO`)
- `logs_table`: UC table name (default: `"otel_logs"`)

### 2.3 UDF tracing (`traced_udf()` and variants)

Works on: Classic, Connect (executor-side)

Decorators: `@traced_udf`, `@traced_pandas_udf`, `traced_map_in_pandas`, `traced_apply_in_arrow`

**Span: `udf.{function_name}`** (customizable via `span_name`)

| Attribute | Type | Description |
|-----------|------|-------------|
| `spark.udf.name` | String | Function name |
| `spark.udf.type` | String | `"scalar"`, `"pandas"`, `"mapInPandas"`, `"applyInArrow"` |
| `spark.udf.batch.size` | Integer | Row count in batch (gated) |
| `spark.task.partition.id` | Integer | Partition ID from TaskContext |
| `spark.task.attempt.number` | Integer | Attempt number |
| `spark.task.attempt.id` | Long | Attempt ID |
| `spark.stage.id` | Long | Stage ID |

Config (Spark conf / environment variables):
| Key | Env var | Default |
|-----|---------|---------|
| `spark.otel.udf.trace.enabled` | `SPARK_OTEL_UDF_TRACE_ENABLED` | `true` |
| `spark.otel.udf.trace.sample.rate` | `SPARK_OTEL_UDF_TRACE_SAMPLE_RATE` | `1.0` |
| `spark.otel.udf.trace.max.spans.per.task` | `SPARK_OTEL_UDF_TRACE_MAX_SPANS_PER_TASK` | `1000` |
| `spark.otel.udf.trace.root.on_missing_parent` | `SPARK_OTEL_UDF_TRACE_ROOT_ON_MISSING_PARENT` | `false` |
| `spark.otel.udf.trace.record.batch.size` | `SPARK_OTEL_UDF_TRACE_RECORD_BATCH_SIZE` | `true` |

Helper: `trace_headers()` returns `{"traceparent": "00-..."}` for outbound HTTP calls from UDFs.

### 2.4 Trace context (`traced_spark()`)

Works on: Classic, Connect, Serverless

```python
with traced_spark(spark, "my.operation"):
    spark.sql("SELECT ...").collect()
```

Creates a parent span and propagates W3C `traceparent` via `session.addTag()` and `session.setLocalProperty()`. Child Spark actions appear under this span.

### 2.5 Streaming (`instrument_streaming()`)

Works on: Classic (requires `StreamingQueryListener` API)

**Log events:**

| Event name | Trigger |
|-----------|---------|
| `streaming.query.started` | onQueryStarted |
| `streaming.query.progress` | onQueryProgress |
| `streaming.query.idle` | onQueryIdle |
| `streaming.query.terminated` | onQueryTerminated |

**Progress log attributes:**

| Attribute | Type |
|-----------|------|
| `spark.streaming.query.id` | String |
| `spark.streaming.query.run_id` | String |
| `spark.streaming.query.name` | String |
| `spark.streaming.batch_id` | Long |
| `spark.streaming.batch_duration_ms` | Long |
| `spark.streaming.input_rows_per_second` | Double |
| `spark.streaming.processed_rows_per_second` | Double |
| `spark.streaming.num_input_rows` | Long |
| `spark.streaming.duration.{phase}_ms` | Long |
| `spark.streaming.watermark` | Long |
| `spark.streaming.state.operator_count` | Integer |
| `spark.streaming.state.total_memory_bytes` | Long |
| `spark.streaming.state.total_rows` | Long |
| `spark.streaming.source_count` | Integer |
| `spark.streaming.source.{idx}.description` | String |
| `spark.streaming.source.{idx}.num_input_rows` | Long |
| `spark.streaming.source.{idx}.input_rows_per_second` | Double |
| `spark.streaming.sink.description` | String |
| `spark.streaming.sink.num_output_rows` | Long |
| `spark.streaming.exception` | String |
| `spark.streaming.error_class` | String |

**Span: `streaming.batch.{query_name}`** — carries all progress attributes above

**Span: `streaming.query.terminated.{query_name}`** — on query termination

**Metrics:**

| Metric | Type | Attributes |
|--------|------|------------|
| `spark.streaming.input_rows_per_second` | Gauge | query.id, source.description |
| `spark.streaming.processed_rows_per_second` | Gauge | query.id |
| `spark.streaming.batch_duration` | Histogram | query.id |
| `spark.streaming.state.memory_used` | Gauge | query.id |
| `spark.streaming.state.rows_total` | Gauge | query.id |
| `spark.streaming.state.rows_updated` | Counter | query.id |
| `spark.streaming.state.rows_dropped_by_watermark` | Counter | query.id |
| `spark.streaming.watermark_delay` | Gauge | query.id |
| `spark.streaming.source.input_rows_per_second` | Gauge | query.id, source.description |
| `spark.streaming.source.input_rows` | Counter | query.id, source.description |
| `spark.streaming.source.offset_lag` | Gauge | query.id, source.description |
| `spark.streaming.sink.output_rows` | Counter | query.id, sink.description |

Config: `spark.otel.streaming.enabled` (default: `true`), `spark.otel.logs.enabled`, `spark.otel.metrics.enabled`, `spark.otel.traces.enabled`

### 2.6 SDP pipelines (`instrument_sdp()`)

Works on: SDP pipelines (classic Spark with DLT runtime)

**Span hierarchy:**
```
sdp.pipeline.update              ← Root span per pipeline update
  └─ sdp.flow.{table_name}      ← One per flow/dataset
       └─ sdp.flow.progress     ← Progress checkpoints (continuous mode)
       └─ sdp.data_quality.expectation  ← DQ expectation results
```

#### `sdp.pipeline.update` span

| Attribute | Type | Description |
|-----------|------|-------------|
| `sdp.update.id` | String | Pipeline update ID |
| `sdp.pipeline.id` | String | Pipeline ID |
| `sdp.pipeline.name` | String | Pipeline name |
| `sdp.update.type` | String | Update type (FULL_REFRESH, etc.) |
| `sdp.trigger.type` | String | Trigger type |
| `sdp.result` | String | Terminal state |
| `sdp.buffer.events_dropped` | Integer | Events dropped from buffer |

#### `sdp.flow.{table_name}` span

| Attribute | Type | Description |
|-----------|------|-------------|
| `sdp.flow.name` | String | Flow/dataset name |
| `sdp.flow.output_rows` | Long | Output row count |
| `sdp.flow.backlog_bytes` | Long | Backlog bytes |
| `sdp.flow.backlog_files` | Long | Backlog file count |
| `sdp.flow.status` | String | Flow status |
| `sdp.flow.id` | String | Flow ID |
| `sdp.source_code.path` | String | Source file path |
| `sdp.source_code.line` | Integer | Source line number |
| `sdp.data_quality.dropped` | Long | DQ dropped records |
| `sdp.data_quality.warned` | Long | DQ warned records |
| `sdp.publishing_mode` | String | Publishing mode |

#### `sdp.data_quality.expectation` log

| Attribute | Type | Description |
|-----------|------|-------------|
| `sdp.expectation.name` | String | Expectation name |
| `sdp.expectation.dataset` | String | Dataset name |
| `sdp.expectation.passed_records` | Long | Passed record count |
| `sdp.expectation.failed_records` | Long | Failed record count |

#### `sdp.flow.batch.{flow_name}` span (continuous mode)

| Attribute | Type | Description |
|-----------|------|-------------|
| `sdp.flow.name` | String | Flow name |
| `sdp.update.id` | String | Update ID |
| `sdp.execution_mode` | String | `"CONTINUOUS"` |
| `sdp.flow.output_rows` | Long | Batch output rows |

**SDP metrics:**

| Metric | Type | Attributes |
|--------|------|------------|
| `sdp.flow.output_rows` | Counter | `sdp.flow.name` |
| `sdp.flow.duration_ms` | Histogram | `sdp.flow.name` |
| `sdp.pipeline.update_duration_ms` | Histogram | `sdp.pipeline.id`, `sdp.pipeline.name` |
| `sdp.data_quality.dropped_records` | Counter | `sdp.flow.name` |
| `sdp.data_quality.warned_records` | Counter | `sdp.flow.name` |
| `sdp.flow.backlog_bytes` | Gauge | `sdp.flow.name` |
| `sdp.flow.in_progress_rows` | Gauge | `sdp.flow.name` |

**Runtime context attributes** (added to root span):

| Attribute | Source |
|-----------|--------|
| `sdp.pipeline.id` | Spark conf `pipelines.id` |
| `sdp.catalog` | Spark conf `pipelines.catalog` |
| `sdp.schema` | Spark conf `pipelines.schema` |
| `sdp.channel` | Spark conf `pipelines.channel` |
| `sdp.pipeline.type` | Spark conf `pipelines.pipelineType` |
| `sdp.target` | Spark conf `pipelines.target` |
| `sdp.execution_mode` | JVM bridge |

## 3. Resource attributes

Attached to every exported span, log, and metric record.

### JVM resource attributes

| Attribute | Source |
|-----------|--------|
| `service.name` | `spark.otel.service.name` (default: `"spark"`) |
| `spark.app.id` | SparkContext |
| `spark.app.name` | SparkContext |
| `spark.driver.host` | SparkContext |
| `spark.driver.port` | SparkContext |
| `otel.sdk.language` | Always `"java"` |
| `spark.otel.resource.attributes.*` | Custom — any key prefixed with this is extracted |

### Python resource attributes

| Attribute | Source |
|-----------|--------|
| `service.name` | Config / default `"spark"` |
| `os.type` | System OS |
| `process.pid` | Python process ID |
| `databricks.is.spark.connect` | Boolean — has `spark.client._channel` |
| `databricks.is.serverless` | Boolean — detected from session type |

### Databricks resource attributes (auto-detected on both JVM and Python)

| Attribute | Spark conf key |
|-----------|----------------|
| `databricks.workspace.id` | `spark.databricks.clusterUsageTags.orgId` |
| `databricks.workspace.url` | `spark.databricks.workspaceUrl` |
| `databricks.cluster.id` | `spark.databricks.clusterUsageTags.clusterId` |
| `databricks.cluster.name` | `spark.databricks.clusterUsageTags.clusterName` |
| `databricks.cluster.source` | `spark.databricks.clusterUsageTags.clusterSource` |
| `databricks.runtime.version` | `spark.databricks.clusterUsageTags.sparkVersion` |
| `databricks.job.id` | `spark.databricks.clusterUsageTags.jobId` |
| `databricks.job.run.id` | Multiple keys / env vars |
| `databricks.job.run.task.id` | Multiple keys / env vars |
| `databricks.job.task.key` | `spark.databricks.clusterUsageTags.jobTaskKey` |
| `databricks.notebook.path` | `spark.databricks.notebook.path` |
| `databricks.compute.type` | Derived from `clusterSource` (`"dlt_pipeline"`, `"job_cluster"`, `"serverless"`, `"interactive"`, `"unknown"`) |
| `databricks.cluster.creator` | `spark.databricks.clusterUsageTags.clusterCreator` |
| `databricks.cluster.policy.id` | `spark.databricks.clusterUsageTags.clusterPolicyId` |
| `databricks.instance.pool.id` | `spark.databricks.clusterUsageTags.poolId` |
| `cloud.provider` | `spark.databricks.clusterUsageTags.cloudProvider` |
| `cloud.region` | `spark.databricks.clusterUsageTags.region` |
| `spark.ui.url` | Spark UI proxy URL (JVM only) |

---

## 4. Configuration reference

### Signal toggles

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.traces.enabled` | `true` | Enable trace export |
| `spark.otel.metrics.enabled` | `true` | Enable metric export |
| `spark.otel.logs.enabled` | `true` | Enable log export |

### Endpoint and auth

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.exporter.otlp.endpoint` | `http://localhost:4318` | OTLP endpoint |
| `spark.otel.exporter.otlp.protocol` | `http/protobuf` | `http/protobuf` or `grpc` |
| `spark.otel.exporter.otlp.headers` | — | `Key1=value1,Key2=value2` |
| `spark.otel.exporter.otlp.timeout` | `10000` | Export timeout (ms) |
| `spark.otel.service.name` | `spark` | Service name |
| `spark.otel.auth.client.id` | — | OAuth client ID |
| `spark.otel.auth.client.secret` | — | OAuth client secret |
| `spark.otel.auth.token.url` | — | OAuth token endpoint |
| `spark.otel.auth.scopes` | `all-apis` | OAuth scopes |
| `spark.otel.auth.token` | — | Static bearer token |
| `spark.otel.auth.fail.fast` | `false` | Fail startup if auth unresolved |
| `spark.otel.connection.validate` | `false` | Health check on startup when explicitly enabled |

### UC table routing

| Key | Description |
|-----|-------------|
| `spark.otel.databricks.traces.table` | UC table for spans |
| `spark.otel.databricks.logs.table` | UC table for logs |
| `spark.otel.databricks.metrics.table` | UC table for metrics |

### Task instrumentation

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.task.mode` | `logs` | `logs`, `hybrid`, `full` |
| `spark.otel.task.sampling.rate` | `0.01` | Probabilistic sampling rate |
| `spark.otel.task.sampling.firstN` | `3` | First N tasks always sampled per stage |
| `spark.otel.task.maxSpansPerStage` | `100` | Max task spans per stage |
| `spark.otel.task.logs.sampling.rate` | `1.0` | Task log sampling (failed always emit) |
| `spark.otel.task.scheduling.diagnostics.enabled` | `false` | Speculative/preemption attributes |

### Executor

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.executor.spans.enabled` | `false` | Executor-side task spans |
| `spark.otel.executor.transport` | `driver_rpc` | `driver_rpc` or `direct` |
| `spark.otel.executor.rpc.omit.zeros` | `true` | Omit zero metrics in RPC |
| `spark.otel.executor.propagate.secrets` | `false` | Propagate auth to executors |
| `spark.otel.executor.spans.queue.size` | `8192` | Executor→driver queue |

### Host metrics

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.host.enabled` | `false` | Enable host metrics |
| `spark.otel.host.interval` | `15` | Poll interval (seconds) |
| `spark.otel.host.disk.devices` | — | Device filter |
| `spark.otel.host.net.interfaces` | — | Interface filter |
| `spark.otel.host.executor.extended.metrics.enabled` | `false` | TCP/PSI metrics |

### Diagnostics

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.diag.enabled` | `false` | Enable periodic diagnostics |
| `spark.otel.diag.interval` | `120` | Collection interval (seconds) |
| `spark.otel.diag.threadDump.enabled` | `true` | Thread dumps |
| `spark.otel.diag.threadDump.maxChars` | `262144` | Truncation limit |
| `spark.otel.diag.threadDump.includeInternal` | `false` | Include OTel threads |
| `spark.otel.diag.heapHisto.enabled` | `true` | Heap histograms |
| `spark.otel.diag.heapHisto.topN` | `50` | Top N classes |
| `spark.otel.diag.heapHisto.live` | `true` | Live objects only |

### Streaming

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.streaming.enabled` | `true` | Enable streaming telemetry |

### Log forwarding

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.log.level` | `WARN` | Log4j appender threshold |
| `spark.otel.log.forwarding.enabled` | `false` | Executor log forwarding |

### Profiling

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.profiling.enabled` | `false` | Enable CPU profiling |
| `spark.otel.profiling.window` | `60` | Profiling window (seconds) |
| `spark.otel.profiling.compress` | `true` | Gzip profiles |
| `spark.otel.profiling.maxBodyBytes` | `9437184` | Max body size (bytes) |

### UDF tracing

| Key | Env var | Default |
|-----|---------|---------|
| `spark.otel.udf.trace.enabled` | `SPARK_OTEL_UDF_TRACE_ENABLED` | `true` |
| `spark.otel.udf.trace.sample.rate` | `SPARK_OTEL_UDF_TRACE_SAMPLE_RATE` | `1.0` |
| `spark.otel.udf.trace.max.spans.per.task` | `SPARK_OTEL_UDF_TRACE_MAX_SPANS_PER_TASK` | `1000` |
| `spark.otel.udf.trace.root.on_missing_parent` | `SPARK_OTEL_UDF_TRACE_ROOT_ON_MISSING_PARENT` | `false` |
| `spark.otel.udf.trace.record.batch.size` | `SPARK_OTEL_UDF_TRACE_RECORD_BATCH_SIZE` | `true` |

### Batch processor tuning

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.bsp.schedule.delay` | `5000` | Batch schedule delay (ms) |
| `spark.otel.bsp.export.timeout` | `30000` | Batch export timeout (ms) |
| `spark.otel.bsp.max.queue.size` | `2048` | Batch queue max size |
| `spark.otel.metric.reader.interval` | `10000` | Metric reader interval (ms) |
| `spark.otel.listener.queue.capacity` | `10000` | Listener event queue capacity |

### Debug

| Key | Default | Description |
|-----|---------|-------------|
| `spark.otel.debug.metrics.enabled` | `false` | Internal health/overhead metrics |
