# Architecture

This document is for contributors working in the implementation, not end users.
It explains how telemetry moves through the system, which runtime owns which signals,
and which invariants matter when changing code.

For runtime-specific detail, see:

- [jvm/ARCHITECTURE.md](../jvm/ARCHITECTURE.md)
- [python/ARCHITECTURE.md](../python/ARCHITECTURE.md)
- [architecture-diagrams.md](architecture-diagrams.md)
- [product-specs/cross-runtime-parity.md](product-specs/cross-runtime-parity.md)

## Scope

`spark-otel` is a multi-runtime instrumentation system for Spark and Databricks.
It does not have a single "agent" or single "SDK bootstrap". It has four primary
execution modes with different control planes:

| Compute model | Primary entry point | Primary language | Why it exists |
| --- | --- | --- | --- |
| Classic Spark | `com.databrickslabs.otel.spark.OtelSparkListener` | Scala/JVM | Full Spark listener access: SQL, jobs, stages, tasks, streaming, executor plugins |
| Spark Connect | `pyspark_otel.connect.instrument_connect()` | Python | Client-side gRPC interception when there is no driver-side listener path |
| Databricks Serverless | `pyspark_otel.connect.instrument_connect()` | Python | Same Connect transport, but this is the only Tier 1 instrumentation point |
| SDP pipelines | `pyspark_otel.sdp.instrument_sdp()` | Python | Pipeline lifecycle tracing from event hooks rather than Spark scheduler events |

There is also a JVM-side Spark Connect helper in `jvm/.../connect/`, but the Python
interceptor is the Tier 1 implementation for Connect and Serverless parity.

## System model

At a high level, the repo has three responsibilities:

1. Discover runtime context and resolve exporter configuration consistently.
2. Turn runtime-specific events into stable OTel traces, metrics, and logs.
3. Export those signals without interfering with Spark's execution path.

The important design constraint is that the data plane is runtime-specific, but the
control plane should be as consistent as possible across runtimes.

```
                      configuration + runtime detection
                                    |
                                    v
    +----------------+    +--------------------+    +-----------------+
    | Classic JVM    |    | Connect/Serverless |    | SDP pipelines   |
    | Spark events   |    | gRPC responses     |    | update events    |
    +--------+-------+    +----------+---------+    +--------+--------+
             |                         |                       |
             v                         v                       v
    +-------------------------------------------------------------------+
    | runtime adapters                                                  |
    |                                                                   |
    | Classic: OtelSparkListener -> OtelEventProcessor                  |
    | Connect: ConnectInterceptor -> _TracedResponseIterator            |
    | SDP: SdpEventHandler                                              |
    +-------------------------------------------------------------------+
             |                         |                       |
             v                         v                       v
    +-------------------------------------------------------------------+
    | OTel SDK providers + exporters                                    |
    |                                                                   |
    | traces -> OTLP        metrics -> OTLP        logs -> OTLP          |
    +-------------------------------------------------------------------+
             |
             v
    +------------------------------+    +-------------------------------+
    | Databricks workspace OTLP    | or | any OTLP backend              |
    | with UC table routing        |    | Jaeger / Grafana / Datadog    |
    +------------------------------+    +-------------------------------+
```

## Architectural invariants

These are the rules contributors should preserve:

1. Runtime-specific collection is acceptable. Runtime-specific config semantics are not.
2. The Classic path must never block Spark's shared `LiveListenerBus`.
3. Serverless and Connect must work with no JVM listener or executor plugin support.
4. Databricks-specific enrichment must be additive and isolated from OSS Spark paths.
5. Signal duplication is a bug. If one layer owns logs or metrics, another layer must back off.
6. Secrets must not flow to executors unless the user explicitly opts in.
7. Shutdown behavior must prefer data durability over aggressive cleanup.

The parity matrix in [product-specs/cross-runtime-parity.md](product-specs/cross-runtime-parity.md)
is not documentation garnish. It is part of the architecture contract.

## Classic runtime

Classic is the deepest and most stateful path. It is the only runtime that can see Spark's
driver event stream and the only runtime that supports the full SQL -> Job -> Stage -> Task
hierarchy on the JVM.

### Entry and isolation

The entry point is `OtelSparkListener`, installed through `spark.extraListeners`.

`OtelSparkListener` does almost no telemetry work directly. Its job is to:

- parse `ListenerConfig` once from `SparkConf`
- initialize the processor on `onApplicationStart`
- enqueue all subsequent events onto a dedicated single-thread executor
- avoid blocking the shared Spark listener bus

This isolation boundary is deliberate. The shared listener bus also feeds the Spark UI,
event log, and cluster lifecycle. Telemetry work on that thread is a platform risk.

### Queueing and backpressure

`OtelSparkListener` uses a bounded `ThreadPoolExecutor` with a single worker thread.

- Queue capacity is `spark.otel.listener.queue.capacity` and defaults to `10000`.
- When the queue overflows, the incoming event is dropped.
- The code intentionally drops the newest event, not the oldest event, because losing
  start events is worse than losing later events for trace reconstruction.

This is one of the core reliability tradeoffs in the system: telemetry degradation is
acceptable; destabilizing Spark is not.

### Processor topology

The worker thread hands events to `OtelEventProcessor`, which is the Classic control hub.
It constructs the signal-specific handlers only if the OTel SDK was initialized successfully.

```
Spark LiveListenerBus
  -> OtelSparkListener
  -> bounded queue
  -> otel-listener thread
  -> OtelEventProcessor
       |- SpanManager
       |- SqlSpanHandler / JobSpanHandler / StageSpanHandler
       |- TaskLogEmitter
       |- TaskSpanEmitter
       |- MetricsRecorder
       |- DiagCollector
       `- streaming / query listeners
```

### Span ownership

Classic trace ownership is split by entity type:

| Entity | Owner |
| --- | --- |
| SQL execution | `SqlSpanHandler` via `SpanManager.startSqlSpan()` |
| Job | `JobSpanHandler` via `SpanManager.startJobSpan()` |
| Stage | `StageSpanHandler` via `SpanManager.startStageSpan()` |
| Task | `TaskSpanEmitter` on the driver, or `OtelTaskPlugin` on executors |

`SpanManager` is the correlation engine. It maintains:

- active SQL spans keyed by execution ID
- active job spans keyed by job ID
- active stage spans keyed by `(stageId, attemptId)`
- job-to-SQL and stage-to-job maps
- stage `Context` objects for task attachment
- bounded completed-stage context caches for retry and shuffle dependency links

Two details matter here:

1. Parent-child relationships are used where the runtime has causal ownership.
2. Span links are used for retries and shuffle dependencies where a strict tree would be wrong.

That distinction is part of the trace schema, not an implementation accident.

### Late binding of Python parent context

Classic spans may have a remote Python parent. That parent arrives through `spark.addTag()`
and job properties, not through a direct Python callback into the JVM.

The system handles this in two places:

- `SpanManager.startSqlSpan()` tries to read `traceparent` from Spark job tags.
- `SpanManager.startJobSpan()` can rebind a previously root SQL span if job properties later
  provide the missing remote parent.

That late-bind path is important for Connect and Databricks notebook races. Do not replace it
with a simpler "parent must exist at SQL start" assumption.

### Metrics and logs

Classic emits metrics and logs off the same event stream:

- `MetricsRecorder` records job duration, stage metrics, task metrics, executor lifecycle, and more.
- `TaskLogEmitter` emits per-task log records, subject to sampling.
- `DiagCollector` emits thread dumps and heap histograms when enabled.
- streaming components emit batch progress, throughput, state, and watermark telemetry.

Task log export has special low-latency treatment. `ListenerConfig` derives a tighter log batch
processor schedule when task logs are enabled so short Databricks jobs do not exit before log
batches drain.

### Executor plugins

Classic has optional executor-side plugins installed through `spark.plugins`.

| Plugin | Responsibility | Key architectural constraint |
| --- | --- | --- |
| `OtelTaskPlugin` | executor wall-clock task spans | avoid duplicate task spans when driver task spans are active |
| `OtelLogPlugin` | Log4j forwarding | executor connections are opt-in, not implicit |
| `HostMetricsPlugin` | `/proc` CPU, memory, disk, network metrics | Linux-only, host-state dependent |

`OtelTaskPlugin` supports two transports:

- `driver_rpc`: executors send serializable span payloads to the driver, and the driver exports them
- `direct`: each executor exports directly to the OTLP backend

`driver_rpc` is the safer default because it avoids exporter fan-out and avoids forcing secrets
onto executors. `direct` exists for environments where the driver is not the right aggregation point.

### Startup, validation, and shutdown

`OtelEventProcessor.create()` performs connection validation before full SDK initialization only when
`spark.otel.connection.validate=true`.

`OtelSetup.createWithConf()` then:

- builds a resource with Spark and Databricks attributes
- resolves endpoint and auth
- constructs tracer, meter, and logger providers
- registers a JVM shutdown hook

The shutdown behavior is intentionally conservative:

- `onApplicationEnd()` force-flushes but does not shut down the SDK
- final shutdown is deferred to the JVM shutdown hook

This avoids racing Spark's own event log flush path, which can otherwise break Spark UI persistence.

## Connect and Serverless runtime

Connect and Serverless do not have the Classic event stream available to Python user code.
The architecture shifts from Spark scheduler events to gRPC interception.

### Primary components

The Tier 1 path is:

- `pyspark_otel.auto.instrument()` for Python-side wrapping and context propagation
- `pyspark_otel.connect.instrument_connect()` for gRPC interception and SDK bootstrap

These layers solve different problems:

| Layer | Responsibility |
| --- | --- |
| `auto.py` | patch `SparkSession.sql` and DataFrame/DataFrameWriter actions, inject `traceparent`, optionally create Python spans |
| `connect.py` | configure SDK, install gRPC interceptor, export traces/logs/metrics from Connect responses |

`auto.py` exists on both Classic and Connect. `connect.py` is only meaningful when the session has a
Spark Connect client and gRPC channel.

### Signal ownership on Python

`auto.py` explicitly checks whether the JVM backend already owns logs and metrics.
If it detects the JVM listener or plugins, it switches Python auto-instrumentation to trace-only mode.

That backoff behavior prevents double-export of logs and metrics in mixed environments.
It is an architectural rule, not just a convenience optimization.

### SDK lifecycle

The Python Connect path owns its own OTel SDK lifecycle.

`connect._configure_sdk()`:

- resolves config from explicit args, Spark conf, environment, and Databricks auto-detect
- fingerprints the resolved config so identical re-installs reuse the same provider state
- shuts down the prior local providers when the fingerprint changes
- installs tracer, logger, and meter providers with OTLP exporters
- registers `atexit` flushing to protect notebook and process shutdown paths

The Python code does not rely on OTel globals alone. Global providers in OTel Python are
effectively single-assignment, so the module also tracks local provider state in `_sdk_state`.

### Auth and header refresh

The Python path uses `_AuthHeaderProvider` plus `_RefreshingExporter`.

This is not just plumbing. Long-lived notebooks and serverless sessions need auth refresh that
happens at export time, not only at SDK construction time.

Auth precedence is:

1. explicit OAuth client credentials
2. static bearer token
3. explicit basic auth
4. Databricks native auth

The "auto" mode follows the same precedence.

### gRPC interception model

`ConnectInterceptor` wraps:

- `ExecutePlan`
- `ReattachExecute`
- `AnalyzePlan` for lightweight analysis spans

The hot path is `_TracedResponseIterator`, which records:

- operation and session IDs
- Arrow batch row counts
- inflight task counts
- plan metrics, capped to avoid pathological event growth
- Databricks initial and trailing response metadata
- end-to-end request duration

This is the Serverless substitute for the JVM listener path. There is no hidden driver-side fallback.
If Connect interception regresses, Serverless telemetry regresses.

### Reflection-based Scala helper

The JVM-side `connect/ConnectInstrumentation.scala` exists for Scala/Connect scenarios.
It reflectively locates the Connect client, wraps the gRPC `Channel`, and swaps stub instances.

That code is intentionally reflective because Spark Connect client internals are not stable enough
to hard-bind against private field names. If you touch that code, preserve the type-driven search
and the tolerant failure model.

## SDP runtime

SDP is a separate control plane. It is not a cut-down version of Classic and it is not a variant
of Connect interception.

`pyspark_otel.sdp.instrument_sdp()` registers an event hook and reconstructs traces from pipeline
update events. The trace model is:

- root span for a pipeline update
- child span per flow or sub-unit of pipeline work
- metrics and logs derived from update progress, quality, backlog, and completion state

Important SDP properties:

- event schemas are treated as unstable and field access is defensive
- runtime context is collected from multiple sources: `spark.conf`, SDP module globals, and Py4J/JVM helpers
- the module owns a separate SDK path because SDP is not guaranteed to share the same Spark client context

Do not try to force SDP into the SQL -> Job -> Stage mental model. It is a pipeline lifecycle model.

## Cross-runtime control-plane contracts

### Endpoint resolution

All runtimes are expected to resolve the OTLP endpoint in the same order:

1. explicit `spark.otel.exporter.otlp.endpoint`
2. Databricks workspace auto-detect to `https://{workspace}/api/2.0/otel`
3. default `http://localhost:4318`

If you change endpoint resolution in one runtime, update the others and update
[product-specs/cross-runtime-parity.md](product-specs/cross-runtime-parity.md).

### Resource parity

Both JVM and Python build resources from a mix of Spark identity and Databricks environment metadata.
The exact code paths differ:

- JVM: `DatabricksDetector`
- Python: `DatabricksResourceDetector`

But the architecture goal is the same:

- stable `service.name`
- stable Spark app identity
- stable Databricks workspace / job / compute attributes where available
- additive Databricks enrichment without breaking OSS Spark

### Table routing

Databricks-specific UC table routing is per signal and happens through OTLP headers.
That means traces, logs, and metrics can be routed independently even when the endpoint is the same.

This is why config parsing carries per-signal tables rather than a single exporter destination string.

### Optional dependency guards

The repo is intentionally tolerant of missing optional dependencies:

- Python OTLP exporters must be behind `try/except ImportError`
- `grpc` is optional in minimal Classic Python environments
- Databricks-only JVM classes must be guarded with `ClassNotFoundException` or equivalent runtime checks

These guards are part of compute portability.

## Module boundaries

The JVM package structure is designed as an inward dependency graph:

```
auth/  databricks/  executor/
   \       |         /
      OtelSetup
          |
    OtelEventProcessor
          |
 trace/  task/  metrics/  host/  streaming/  diag/
```

The intent is:

- leaf packages contain runtime-specific or signal-specific mechanics
- `OtelSetup` owns SDK construction
- `OtelEventProcessor` owns event fan-out and lifecycle
- signal handlers should not reach sideways into unrelated domains unless the relationship is explicit

On Python, the package is looser but still split by concern:

| Module | Role |
| --- | --- |
| `config.py` | shared config model and resolution helpers |
| `auto.py` | public auto-instrumentation entry point |
| `connect.py` | Connect/Serverless SDK + gRPC path |
| `resource.py` | Databricks resource detection |
| `sdp.py` | SDP event-hook path |
| `udf.py` | executor-side Python trace context and UDF spans |
| `log_export.py`, `metric_export.py`, `trace_export.py` | focused export helpers |

When adding a feature, decide first whether it is:

- a runtime capability
- a signal capability
- a shared config or schema capability

Do not hide a shared contract inside a runtime-specific file.

## Failure model

The system prefers controlled degradation over catastrophic failure.

### What can degrade

- listener queue drops under load
- missing optional exporters or gRPC libraries
- missing Databricks-specific classes outside Databricks
- auth refresh failures that can fall back to cached auth

### What can fail fast

- explicit auth failures when fail-fast is requested
- endpoint validation when `spark.otel.connection.validate=true`
- invalid config values that would make runtime behavior ambiguous

The key point is that fail-fast behavior is opt-in and should remain explicit.
Silent best-effort and explicit startup contracts are both supported, but they should never be confused.

## Contributor guidance

When changing architecture-sensitive code, check the following first:

1. Does this change alter signal ownership across runtimes?
2. Does it change endpoint, auth, or resource parity?
3. Does it introduce blocking work on Spark's shared control paths?
4. Does it duplicate export or move secrets onto executors?
5. Does it require parity-matrix or compute-support updates?

Typical extension points:

- add a new Classic signal by extending `OtelEventProcessor` fan-out and keeping queue isolation intact
- add a new span attribute by updating the relevant builder and reviewing cross-runtime parity
- add executor-visible data by extending explicit propagation paths rather than reading driver-only state
- add Connect attributes in `_TracedResponseIterator` without assuming Spark proto stability beyond what the current client exposes
- add SDP fields defensively using `.get()` and version-tolerant parsing

## Related documents

- [jvm/ARCHITECTURE.md](../jvm/ARCHITECTURE.md): JVM module map and Classic plugin details
- [python/ARCHITECTURE.md](../python/ARCHITECTURE.md): Python package architecture and public entry points
- [product-specs/compute-support.md](product-specs/compute-support.md): supported compute matrix
- [product-specs/cross-runtime-parity.md](product-specs/cross-runtime-parity.md): runtime contract matrix
- [reliability.md](reliability.md): operational reliability goals
- [security.md](security.md): secret-handling and sensitive-data review criteria
