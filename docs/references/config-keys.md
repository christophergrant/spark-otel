# Configuration Keys Reference

All configuration is via `spark.otel.*` Spark config keys. Most keys are shared across JVM and Python; platform-specific sections are marked **[JVM-only]** or **[Python-only]**.

## Required (Databricks)

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.databricks.traces.table` | — | UC table for spans |
| `spark.otel.databricks.logs.table` | — | UC table for logs |
| `spark.otel.databricks.metrics.table` | — | UC table for metrics |

## Required (OSS Spark / non-Databricks)

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.exporter.otlp.endpoint` | `http://localhost:4318` | Auto-detected on Databricks |
| `spark.otel.exporter.otlp.protocol` | `http/protobuf` | `http/protobuf` or `grpc` |
| `spark.otel.exporter.otlp.headers` | — | Extra exporter headers as comma-separated `k=v` pairs |
| `spark.otel.auth.client.id` | — | OAuth2 client ID |
| `spark.otel.auth.client.secret` | — | OAuth2 secret (`{{secrets/scope/key}}`) |

## Export Connector

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.exporter.connector` | `unary` (auto: `streaming_grpc` when `zerobus.server.endpoint` is set) | JVM exporter connector: `unary` or `streaming_grpc` |
| `spark.otel.exporter.zerobus.server.endpoint` | — | ZeroBus gRPC endpoint; setting this also auto-selects `streaming_grpc` connector |
| `spark.otel.exporter.zerobus.workspace.endpoint` | auto-derived | Required for `streaming_grpc` unless the OTLP endpoint already ends in `/api/2.0/otel` |
| `spark.otel.exporter.zerobus.max.inflight` | `1024` | Max in-flight streaming exports |
| `spark.otel.exporter.zerobus.recovery` | `true` | Enable streaming connector recovery/reconnect |

## Signal toggles

| Key | Default |
|-----|---------|
| `spark.otel.traces.enabled` | `true` |
| `spark.otel.metrics.enabled` | `true` |
| `spark.otel.logs.enabled` | `true` |
| `spark.otel.streaming.enabled` | `true` |
| `spark.otel.host.enabled` | `false` |
| `spark.otel.diag.enabled` | `false` |
| `spark.otel.connection.validate` | `false` |

## Host / diag advanced [JVM-only]

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.host.interval` | `15` | Host metrics collection interval (seconds) |
| `spark.otel.host.disk.devices` | — | Optional comma-separated allowlist of disk devices |
| `spark.otel.host.disk.detailed.enabled` | `false` | Emit detailed per-device disk counters and raw I/O timing gauges in addition to the default interval-derived disk contention metrics |
| `spark.otel.host.net.interfaces` | — | Optional comma-separated allowlist of network interfaces |
| `spark.otel.host.executor.extended.enabled` | `false` | Emit the extended executor CPU breakdown and load gauges in addition to the default stability-focused host metrics. Driver host metrics stay full-fidelity. |
| `spark.otel.diag.interval` | `120` | Diagnostics loop interval (seconds) |
| `spark.otel.diag.threadDump.enabled` | `true` | Enable periodic thread dumps |
| `spark.otel.diag.threadDump.maxChars` | `262144` | Max emitted thread dump chars |
| `spark.otel.diag.threadDump.includeInternal` | `false` | Include internal Spark/otel threads in dumps |
| `spark.otel.diag.heapHisto.enabled` | `true` | Enable heap histogram snapshots |
| `spark.otel.diag.heapHisto.topN` | `50` | Number of classes emitted per histogram |
| `spark.otel.diag.heapHisto.live` | `true` | Request live-only heap histogram where supported |

## Task modes [JVM-only]

| Key | Default | Values |
|-----|---------|--------|
| `spark.otel.task.mode` | `full` | `logs`, `hybrid`, `full` |
| `spark.otel.task.sampling.rate` | `0.0` | Probabilistic rate (hybrid) |
| `spark.otel.task.sampling.firstN` | `3` | Always capture first N tasks |
| `spark.otel.task.maxSpansPerStage` | `100` | Circuit breaker |
| `spark.otel.task.logs.sampling.rate` | `1.0` | Probabilistic task log sampling (0.0-1.0); failed tasks always emitted |
| `spark.otel.task.scheduling.diagnostics.enabled` | `false` | Emit rare scheduler edge-case attributes like `spark.task.speculative`, `spark.task.killed`, and preemption markers on driver-observed task telemetry |

## Logging

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.log.level` | `WARN` | Log4j forwarding level threshold for `OtelLogPlugin` |

## Resource Attributes

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.service.name` | `spark` | OTel `service.name` resource attribute |
| `spark.otel.resource.attributes.*` | — | JVM listener custom resource attributes; the suffix after the prefix becomes the emitted attribute key |

## Python UDF tracing [Python-only]

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.udf.trace.enabled` | `true` | Enable executor-side UDF wrapper span creation |
| `spark.otel.udf.trace.sample.rate` | `1.0` | UDF span sampling rate in `[0.0, 1.0]` |
| `spark.otel.udf.trace.max.spans.per.task` | `1000` | Per-task cap for wrapper-created UDF spans |
| `spark.otel.udf.trace.root.on.missing_parent` | `false` | Start root spans when no propagated parent context exists |
| `spark.otel.udf.trace.record.batch.size` | `true` | Record inferred batch sizes on pandas/map/arrow UDF spans |

## Executor telemetry transport

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.executor.spans.enabled` | `false` | Enable executor-side task spans via SparkPlugin |
| `spark.otel.executor.transport` | `driver_rpc` | Global executor transport mode: `direct` or `driver_rpc` |
| `spark.otel.executor.propagate.secrets` | `false` | Allow explicit auth credentials to be propagated to executors when direct executor export is enabled |
| `spark.otel.log.forwarding.enabled` | `false` | Enable executor-side Log4j WARN+ forwarding via OtelLogPlugin. Always opt-in. |
| `spark.otel.executor.spans.queue.size` | `8192` | DriverSpanReceiver queue capacity (driver_rpc mode) |
| `spark.otel.executor.rpc.omit.zeros` | `true` | Omit zero-value task metric attributes from executor→driver RPC to reduce wire size. Missing metrics default to 0 on the driver. Set `false` for explicit zeros on every span. |

## Batch processor tuning

| Key | Default |
|-----|---------|
| `spark.otel.bsp.schedule.delay` | `5000` ms |
| `spark.otel.bsp.export.timeout` | `30000` ms |
| `spark.otel.bsp.max.queue.size` | `2048` |
| `spark.otel.exporter.otlp.timeout` | `10000` ms |
| `spark.otel.metric.reader.interval` | `10000` ms |
| `spark.otel.listener.queue.capacity` | `10000` | Bounded listener event queue; oldest events dropped when full |

## Debug

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.debug.metrics.enabled` | `false` | Enable `otel.debug.*` instruments measuring telemetry overhead (export counts, drops, RPC bytes, queue depths, latencies) |
| `spark.otel.python.log.level` | env/default | **[Python-only]** Python package log level override (Connect/auto instrumentation) |

## Auth

| Key | Default | Notes |
|-----|---------|-------|
| `spark.otel.auth.mode` | `auto` | Python auth selection: `auto`, `oauth`, `bearer`, `basic`, `native`, `custom`, `none` |
| `spark.otel.auth.client.id` | — | OAuth2 service principal |
| `spark.otel.auth.client.secret` | — | Use `{{secrets/scope/key}}` |
| `spark.otel.auth.token` | — | Static bearer token |
| `spark.otel.auth.token.url` | auto-derived | OIDC token endpoint |
| `spark.otel.auth.scopes` | `all-apis` | OAuth2 scopes |
| `spark.otel.auth.basic.username` | — | Python basic-auth username |
| `spark.otel.auth.basic.password` | — | Python basic-auth password |
| `spark.otel.auth.headers` | — | Python custom auth headers as comma-separated `k=v` pairs |
| `spark.otel.auth.fail.fast` | `false` | Raise or fail startup on invalid auth/table config instead of warning and continuing |
