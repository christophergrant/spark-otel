# Configuration Reference

All configuration is via Spark config keys (`spark.otel.*`). On Databricks, the workspace OTLP endpoint is auto-detected and native auth is attempted when possible, so most users only need the UC table names.

## Required (Databricks)

| Key | What it does |
|-----|-------------|
| `spark.otel.databricks.traces.table` | UC table for spans (e.g. `catalog.schema.otel_spans`) |
| `spark.otel.databricks.logs.table` | UC table for logs |
| `spark.otel.databricks.metrics.table` | UC table for metrics |

## Required (OSS Spark / non-Databricks)

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.exporter.otlp.endpoint` | `http://localhost:4318` | OTLP endpoint. Usually auto-detected on Databricks; set explicitly for OSS Spark or external collectors |
| `spark.otel.exporter.otlp.protocol` | `http/protobuf` | `http/protobuf` or `grpc` |
| `spark.otel.exporter.otlp.headers` | — | Extra headers as comma-separated `k=v` pairs |
| `spark.otel.service.name` | `spark` | Service name on all telemetry |
| `spark.otel.auth.client.id` | — | OAuth2 client ID |
| `spark.otel.auth.client.secret` | — | OAuth2 client secret (use `{{secrets/scope/key}}` on Databricks) |

## Signal toggles

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.traces.enabled` | `true` | Enable/disable trace export |
| `spark.otel.metrics.enabled` | `true` | Enable/disable metric export |
| `spark.otel.logs.enabled` | `true` | Enable/disable log export |

## Task instrumentation

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.task.mode` | `logs` | `logs`, `hybrid` (smart sampling), or `full` (every task) |
| `spark.otel.task.logs.sampling.rate` | `1.0` | Task log sampling rate `[0.0, 1.0]`; failed tasks always emitted |
| `spark.otel.task.sampling.rate` | `0.01` | Probabilistic sampling for hybrid mode |
| `spark.otel.task.sampling.firstN` | `3` | Always capture first N tasks per stage |
| `spark.otel.task.maxSpansPerStage` | `100` | Circuit breaker for hybrid/full mode |
| `spark.otel.task.scheduling.diagnostics.enabled` | `false` | Emit rare scheduling edge-case attributes such as speculative execution and preemption markers on driver-observed task telemetry |

## Auth

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.auth.client.id` | — | OAuth2 client ID for explicit auth |
| `spark.otel.auth.client.secret` | — | OAuth2 client secret for explicit auth |
| `spark.otel.auth.token` | — | Static bearer token (OSS Spark) |
| `spark.otel.auth.token.url` | auto | OAuth token endpoint URL |
| `spark.otel.auth.scopes` | `all-apis` | OAuth scopes |
| `spark.otel.auth.fail.fast` | `false` | Fail startup if auth cannot be resolved |
| `spark.otel.connection.validate` | `false` | Validate endpoint connectivity at startup when you want explicit fail-fast setup |

## Host metrics

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.host.enabled` | `false` | Collect CPU/memory/disk/network from `/proc` |
| `spark.otel.host.interval` | `15` | Collection interval (seconds) |
| `spark.otel.host.disk.devices` | all | Comma-separated disk device allowlist |
| `spark.otel.host.disk.detailed.enabled` | `false` | Emit detailed per-device disk counters (`*.bytes`, `*.ops`, merged ops, raw I/O times, in-progress I/O) in addition to the default contention-focused disk gauges |
| `spark.otel.host.shuffle.service.enabled` | `false` | Emit worker-side shuffle-service process metrics when the process is discoverable from `/proc` on classic worker nodes |
| `spark.otel.host.shuffle.service.detailed.enabled` | `false` | Emit detailed shuffle-service process counters (raw `/proc/<pid>/io`, page faults, context switches, virtual memory) in addition to the default small metric set |
| `spark.otel.host.net.interfaces` | all | Comma-separated network interface allowlist |

Requires: `spark.plugins = com.databrickslabs.otel.spark.host.HostMetricsPlugin`

## JVM diagnostics

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.diag.enabled` | `false` | Periodic thread dumps + heap histograms |
| `spark.otel.diag.interval` | `120` | Collection interval (seconds) |
| `spark.otel.diag.threadDump.enabled` | `true` | Include thread dumps |
| `spark.otel.diag.heapHisto.enabled` | `true` | Include heap histograms |
| `spark.otel.diag.heapHisto.topN` | `50` | Top N classes by instance count |

## Executor spans

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.executor.spans.enabled` | `false` | Enable executor-side task spans via `OtelTaskPlugin` |
| `spark.otel.executor.transport` | `driver_rpc` | `driver_rpc` (route through driver) or `direct` (each executor exports) |
| `spark.otel.executor.spans.queue.size` | `8192` | Driver receiver queue size for `driver_rpc` transport |

## Log forwarding

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.log.forwarding.enabled` | `false` | Forward executor Log4j logs as OTel log records |
| `spark.otel.log.level` | `WARN` | Minimum log level to forward |

Requires: `spark.plugins = com.databrickslabs.otel.spark.OtelLogPlugin`

## Streaming

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.streaming.enabled` | `true` | Structured Streaming query listener |

## Batch processor tuning

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.bsp.schedule.delay` | `5000` | Flush interval (ms) |
| `spark.otel.bsp.export.timeout` | `30000` | Export timeout (ms) |
| `spark.otel.bsp.max.queue.size` | `2048` | Max queued items before dropping |
| `spark.otel.exporter.otlp.timeout` | `10000` | HTTP request timeout (ms) |
| `spark.otel.metric.reader.interval` | `10000` | Metric export interval (ms) |
| `spark.otel.listener.queue.capacity` | `10000` | Internal event queue capacity |

## Debug and internal

| Key | Default | What it does |
|-----|---------|-------------|
| `spark.otel.debug.metrics.enabled` | `false` | Emit internal debug metrics (listener event counts, export latency) |
| `spark.otel.diag.threadDump.maxChars` | `262144` | Max characters for thread dump log body |
| `spark.otel.diag.threadDump.includeInternal` | `false` | Include JVM internal threads in dumps |
| `spark.otel.diag.heapHisto.live` | `true` | Only count live objects in heap histogram |
| `spark.otel.executor.propagate.secrets` | `false` | Allow explicit auth secrets in executor plugin extraConf (security-sensitive) |
| `spark.otel.executor.rpc.omit.zeros` | `true` | Omit zero-value task metrics from driver RPC to reduce wire size |
| `spark.otel.host.executor.extended.enabled` | `false` | Extended executor CPU/load gauges beyond the default stability-focused host metrics |

## Common recipes

**Standard setup (traces + logs + metrics):**
```
spark.otel.databricks.traces.table      catalog.schema.otel_spans
spark.otel.databricks.logs.table        catalog.schema.otel_logs
spark.otel.databricks.metrics.table     catalog.schema.otel_metrics
```

**Performance debugging:**
```
spark.otel.task.mode                    hybrid
spark.otel.host.enabled                 true
spark.plugins                           com.databrickslabs.otel.spark.host.HostMetricsPlugin
```

**Deep investigation:**
```
spark.otel.task.mode                    full
spark.otel.diag.enabled                 true
spark.otel.host.disk.detailed.enabled   true
spark.plugins                           com.databrickslabs.otel.spark.host.HostMetricsPlugin,com.databrickslabs.otel.spark.OtelLogPlugin
```
