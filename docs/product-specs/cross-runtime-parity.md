# Cross-Runtime Parity Matrix

## Principle

No feature is complete unless it works correctly on all Tier 1 compute configurations.
This document is the single source of truth for what each runtime supports.

## Signal Parity

| Signal | Classic (JVM) | Connect/Serverless (Python) | SDP (Python) | Notes |
|--------|:---:|:---:|:---:|-------|
| **Traces: SQL spans** | Y | Y (gRPC interceptor) | N | SDP has no SQL execution model |
| **Traces: Job spans** | Y | N | N | JVM-only concept |
| **Traces: Stage spans** | Y | N | N | JVM-only concept |
| **Traces: Task spans** | Y (driver or executor) | N | N | JVM-only concept |
| **Traces: UDF spans** | N (JVM side) | Y (Python wrappers) | Y (Python wrappers) | Requires explicit wrapper adoption |
| **Metrics: Job duration** | Y | Y (query duration) | N | |
| **Metrics: Stage shuffle/spill** | Y | N | N | JVM-only metrics |
| **Metrics: Host (CPU/mem/disk)** | Y (SparkPlugin) | N | N | Requires /proc access |
| **Metrics: Shuffle-service process** | Y (SparkPlugin) | N | N | Classic-only worker-side process discovery via `/proc` |
| **Metrics: Codahale bridge** | Y (OtelCodahaleSink) | N | N | JVM-only sink |
| **Metrics: Streaming batch** | Y (OtelStreamingQueryListener) | Y (via auto.py patch) | N | |
| **Logs: App lifecycle** | Y | Y | Y | start/end events |
| **Logs: Task completion** | Y | N | N | JVM-only |
| **Logs: Log4j forwarding** | Y (OtelLogPlugin) | N | N | JVM-only |
| **Logs: Streaming progress** | Y | Y | N | |
| **Logs: JVM diagnostics** | Y (DiagCollector) | N | N | JVM-only |
| **Auth: Databricks native** | Y | Y | Y | Auto-detected |
| **Auth: OAuth SP** | Y | Y | Y | |
| **Auth: Static token** | Y | Y | Y | |
| **Context propagation** | Y (trace_headers) | Y (trace_headers) | N | |
| **Profiling** | Y (async-profiler agent) | N | N | JVM-only |

## Attribute Parity

Resource attributes that MUST be present on all signals, per runtime:

| Attribute | Classic | Connect/Serverless | SDP |
|-----------|:---:|:---:|:---:|
| `service.name` | Y | Y | Y |
| `spark.app.name` | Y | Y | Y |
| `spark.app.id` | Y | Y (session ID) | Y |
| `databricks.workspace.id` | Y | Y | Y |
| `databricks.cluster.id` | Y | N (serverless) | N |
| `databricks.compute.type` | Y | Y | Y |
| `databricks.job.id` | Y | Y | Y |
| `databricks.job.run.id` | Y | Y | Y |
| `cloud.region` | Y | Y | Y |
| `cloud.provider` | Y | Y | Y |

## Endpoint Resolution Parity

All paths MUST resolve endpoints identically:

1. Explicit: `spark.otel.exporter.otlp.endpoint`
2. Databricks auto: `spark.databricks.workspaceUrl` -> `https://{host}/api/2.0/otel`
3. Default: `http://localhost:4318`

| Path | Implementation |
|------|---------------|
| JVM | `OtelSetup.resolveEndpoint()` + `DatabricksDetector.resolveEndpoint()` |
| Python | `connect._configure_sdk()` |
| Executor | Receives resolved endpoint from driver via `extraConf` |

## Config Key Parity

Config keys that apply across runtimes MUST be parsed consistently:

| Key | JVM (ListenerConfig) | Python (config.py / connect.py) | Notes |
|-----|:---:|:---:|-------|
| `spark.otel.traces.enabled` | Y | Y | |
| `spark.otel.metrics.enabled` | Y | Y | |
| `spark.otel.logs.enabled` | Y | Y | |
| `spark.otel.exporter.otlp.endpoint` | Y | Y | |
| `spark.otel.exporter.otlp.protocol` | Y | Y | |
| `spark.otel.auth.*` | Y | Y | |
| `spark.otel.service.name` | Y | Y | |
| `spark.otel.connection.validate` | Y | Y | |

## Verification

When modifying shared code, run both:
```
make test-jvm                               # Classic path
cd python && python -m pytest tests/ -v     # Connect/Serverless/SDP path
```

When adding a new feature or signal, update this matrix and confirm the correct
cells are marked before merging.
