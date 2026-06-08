# TLA+ Formal Verification Assessment

**Project:** otel-spark-listener (JVM + Python)
**Date:** 2026-03-14
**Scope:** Concurrency, state machines, distributed coordination, shutdown ordering

---

## 1. Executive Summary

The otel-spark-listener is a distributed telemetry system spanning a Spark driver JVM,
multiple executor JVMs, and a Python process. It exhibits several classes of concurrency
that are excellent candidates for TLA+ modeling:

- **Multi-phase lifecycle management** with volatile-guarded lazy initialization
- **Distributed span transfer** from executors to driver via Spark RPC with bounded queues
- **Ordered shutdown** across 6+ components with flush-before-close dependencies
- **Concurrent map management** (active spans) under high-frequency Spark events
- **Cross-language coordination** (Python patches JVM-created SparkSession)

**Risk verdict:** The shutdown ordering and executor-to-driver span transfer are the
highest-value TLA+ targets. Both have empirically-motivated defensive code (rate-limited
warnings, drop counters, flush timeouts) suggesting past or anticipated bugs.

---

## 2. Component Inventory

### 2.1 JVM — Driver Side

| Component | Concurrency Pattern | Risk | TLA+ Value |
|-----------|-------------------|------|------------|
| **OtelEventProcessor** | @volatile running/meter/spanManager; AtomicBoolean shuttingDown; AtomicLong lastLogTime; event queue with bounded drain | HIGH | Lifecycle state machine with event ordering |
| **SpanManager** | ConcurrentHashMap for active spans; @volatile activeTracer; synchronized blocks for span lookup/create/end | HIGH | Concurrent map invariants (no orphaned spans, no double-end) |
| **JobSpanHandler** | ConcurrentHashMap jobSpans; span create/end keyed on jobId | MEDIUM | Subset of SpanManager — models job-level span lifecycle |
| **StageSpanHandler** | ConcurrentHashMap stageSpans; stage-to-job parent linking | MEDIUM | Parent-child span consistency |
| **OtelSetup** | AtomicBoolean shutdownHookRegistered; one-shot SDK init; protocol branching (HTTP/gRPC) | MEDIUM | Init-once with shutdown hook idempotency |
| **DriverSpanReceiver** | AtomicLong counters (dropped, received, exported); receives spans from executors via RPC | HIGH | Distributed transfer protocol with backpressure |
| **OtelSparkListener** | @volatile eventProcessor; AtomicLong totalDropped; thin delegator | LOW | Simple delegation — covered by OtelEventProcessor model |
| **ListenerConfig** | Immutable after construction; HOCON parsing | LOW | No concurrency — configuration is a value |
| **HostMetricsPlugin** | @volatile recorder/scheduler/collectionTask; ScheduledExecutorService | MEDIUM | Periodic task lifecycle (start/collect/shutdown) |
| **HostMetricsRecorder** | @volatile lastSnapshot/running; AtomicLong lastLogTime | MEDIUM | Snapshot consistency under concurrent reads |
| **HostMetricsRegistry** | AtomicLong counters; ObservableLongGauge callbacks | LOW | Monotonic counters — simple |
| **StaticTokenAuthProvider** | @volatile headersMap | LOW | Simple volatile publish |

### 2.2 JVM — Executor Side

| Component | Concurrency Pattern | Risk | TLA+ Value |
|-----------|-------------------|------|------------|
| **OtelTaskPlugin** | @volatile tracer/tracerProvider/enabled/executorId; per-task init | HIGH | Lazy init race on first task; enabled-flag gating |
| **RpcSpanExporter** | AtomicLong dropped/lastWarnLog; CAS-based rate limiting; sends to driver via RPC | HIGH | Bounded-queue send with drop semantics |
| **ReconstructedSpanData** | Immutable DTO for serialized spans | LOW | Pure data — no concurrency |
| **OtelLogPlugin** (executor) | @volatile appender/loggerProvider | LOW | Same pattern as driver variant |
| **HostMetricsPlugin** (executor) | @volatile recorder/scheduler | LOW | Same pattern as driver variant |

### 2.3 Python

| Component | Concurrency Pattern | Risk | TLA+ Value |
|-----------|-------------------|------|------------|
| **auto.py** | threading.Lock for instrument(); global _instrumented flag; monkey-patches SparkSession.sql() and DataFrame actions | MEDIUM | Double-instrumentation guard (classic init-once) |
| **udf.py** | threading.Lock _COUNTER_LOCK; per-task span counting with LRU eviction at 4096 entries; _reserve_span_slot() | MEDIUM | Bounded counter map with eviction |
| **connect.py** | Detects Spark Connect vs classic; conditional patching | LOW | Decision tree, not concurrent |
| **config.py** | Reads env vars and SparkConf; immutable after init | LOW | No concurrency |
| **resource.py** | Builds OTel Resource; reads Databricks context | LOW | One-shot construction |
| **sdp.py** | Structured Data Publishing pipeline; constructs batch payloads | LOW | Stateless transform |
| **telemetry_query.py** | SQL query builder for telemetry tables | LOW | Pure functions |
| **mcp_server.py** | MCP tool definitions; stateless handlers | LOW | Request/response — no shared state |
| **volume_export.py** | Writes telemetry to UC Volumes as files | LOW | File I/O — idempotent writes |

---

## 3. Risk-Ranked TLA+ Candidates

### Priority 1 (HIGH) — Write specs now

#### 3.1 Span Lifecycle (SpanManager + JobSpanHandler + StageSpanHandler)

**What:** Spans are created on job/stage start, tracked in ConcurrentHashMaps, and
ended on job/stage completion. Speculative execution, task retries, and AQE
re-optimization can cause duplicate or out-of-order events.

**Why TLA+:**
- The ConcurrentHashMap `putIfAbsent`/`remove` pattern is classic compare-and-swap
  territory where interleaving matters
- Orphaned spans (started but never ended) waste memory and produce bad telemetry
- Double-ended spans produce duplicate exports

**Key invariants to check:**
1. `NoOrphanedSpans`: Every span that is started is eventually ended (liveness)
2. `NoDoubleEnd`: A span is ended at most once (safety)
3. `ParentConsistency`: A stage span's parent job span is always started before
   the stage span (safety)
4. `MapBounded`: The active spans map size is bounded by max concurrent jobs × stages

**See:** [SpanLifecycle.tla](SpanLifecycle.tla)

#### 3.2 Shutdown Ordering

**What:** On application end, the system must: (1) stop accepting new events,
(2) flush in-flight spans, (3) flush metrics, (4) shut down the OTel SDK,
(5) close exporters. The JVM shutdown hook, Spark listener's onApplicationEnd,
and the OTel SDK's own shutdown compete for ordering.

**Why TLA+:**
- Shutdown code has explicit `shuttingDown` AtomicBoolean, `running` volatile,
  and flush-with-timeout patterns — defensive code suggesting ordering bugs
- If the SDK shuts down before spans are flushed, telemetry is lost
- If exporters close before the SDK flushes, exports fail silently
- The Python side has its own shutdown (`atexit` handlers) that must not
  race with JVM shutdown

**Key invariants to check:**
1. `FlushBeforeClose`: All buffered spans/metrics are flushed before the SDK
   shuts down (safety)
2. `NoExportAfterClose`: No export attempt occurs after the exporter is closed
   (safety)
3. `EventualShutdown`: The system eventually reaches a fully-shut-down state
   (liveness)
4. `IdempotentShutdown`: Multiple shutdown triggers converge to the same
   final state (safety)

**See:** [ShutdownOrdering.tla](ShutdownOrdering.tla)

#### 3.3 Executor-to-Driver Span Transfer (RpcSpanExporter + DriverSpanReceiver)

**What:** Executors serialize completed task spans and send them to the driver
via Spark's internal RPC mechanism. The driver receives them through
DriverSpanReceiver and re-exports through the OTel SDK.

**Why TLA+:**
- RpcSpanExporter has explicit drop counters and CAS-based rate-limited warnings
- Bounded queue semantics: when the driver is slow, executors must drop
- Multiple executors send concurrently to one driver receiver
- Network partitions (executor lost) must not leak driver-side state

**Key invariants to check:**
1. `NoSpanDuplication`: A span exported by an executor appears at most once
   at the driver (safety)
2. `BoundedMemory`: The driver's receive buffer is bounded (safety)
3. `DropAccounting`: dropped + received + in_flight = total_generated (safety)
4. `EventualDelivery`: Under fair scheduling without partition, all spans
   are eventually delivered or explicitly dropped (liveness)

**See:** [ExecutorSpanTransfer.tla](ExecutorSpanTransfer.tla)

### Priority 2 (MEDIUM) — Model if Priority 1 finds bugs

#### 3.4 Python Instrumentation Guard

**What:** `auto.py` uses a threading.Lock + global boolean to ensure
`instrument()` is called exactly once, even if multiple threads race.

**Why TLA+:** Classic double-checked locking pattern. Simple but
worth a quick spec to verify the lock protocol is correct.

**See:** [PythonInstrumentation.tla](PythonInstrumentation.tla)

#### 3.5 UDF Span Rate Limiting

**What:** `udf.py` maintains a per-task span counter map with a global lock
and LRU eviction at 4096 entries. `_reserve_span_slot()` returns whether
a span should be created.

**Why TLA+:** The LRU eviction under contention could theoretically allow
a task to exceed its span limit if its counter entry is evicted and recreated.

**Candidate invariants:**
1. `SpanLimitHonored`: No task ever creates more than `max_spans` spans
   (may be violated by eviction — worth checking)
2. `MapBounded`: Counter map never exceeds 4096 entries

#### 3.6 Host Metrics Periodic Collection

**What:** HostMetricsPlugin schedules periodic collection via
ScheduledExecutorService. The recorder reads /proc files and computes deltas.

**Why TLA+:** The `@volatile lastSnapshot` read-modify-write could lose
an update if the scheduler fires twice concurrently (unlikely but possible
with thread pool saturation).

### Priority 3 (LOW) — Not worth modeling

- **ListenerConfig / config.py**: Immutable after construction
- **StaticTokenAuthProvider**: Simple volatile publish, one writer
- **connect.py**: Decision tree, no concurrency
- **resource.py / sdp.py / telemetry_query.py / mcp_server.py**: Stateless or one-shot

---

## 4. Cross-Cutting Concerns

### 4.1 Volatile Without Lock (JVM)

The codebase relies heavily on `@volatile` for visibility without mutual exclusion.
This is correct for the publish-once-read-many pattern (init, then read in hot path),
but fragile if any field transitions through more than two states. The SpanManager's
`@volatile activeTracer` is set once during init and read on every event — safe.
But `HostMetricsRecorder.@volatile lastSnapshot` is updated periodically — a
read-modify-write race is possible if two collection cycles overlap.

**TLA+ recommendation:** Model HostMetricsRecorder with two concurrent collection
threads to verify snapshot consistency.

### 4.2 AtomicLong CAS Patterns (JVM)

`RpcSpanExporter` uses `compareAndSet` on `lastWarnLog` to rate-limit log warnings.
This is a classic CAS loop that can theoretically livelock under extreme contention.
Not worth a TLA+ spec (the CAS is on a non-critical-path logging timer), but noted.

### 4.3 Python-JVM Boundary

Python's `instrument()` monkey-patches `SparkSession.sql()` which ultimately calls
into the JVM via Py4J. The JVM listener receives the same SQL execution as a Spark
event. This creates a **diamond dependency**: the same logical operation is observed
by both the Python tracer and the JVM listener.

**TLA+ recommendation:** Model the diamond to verify that span parent-child
relationships are consistent (Python span is parent of JVM span, not sibling).

### 4.4 Event Queue Drain (JVM)

`OtelEventProcessor` appears to use a bounded event queue with drain logic. If the
queue fills, events are dropped (tracked by `totalDropped`). The drain loop and the
enqueue path are concurrent.

**TLA+ recommendation:** This is subsumed by the ShutdownOrdering spec — the
critical question is whether the drain completes before shutdown closes the exporters.

---

## 5. Suggested Model Checking Configuration

For each spec, use TLC with these settings:

| Spec | Workers | States (est.) | Time (est.) |
|------|---------|---------------|-------------|
| SpanLifecycle | 4 | ~10M with 3 jobs × 3 stages | 2-5 min |
| ShutdownOrdering | 2 | ~500K with 4 components | <1 min |
| ExecutorSpanTransfer | 4 | ~5M with 2 executors × 3 spans | 1-3 min |
| PythonInstrumentation | 1 | ~1K with 3 threads | <1 sec |

---

## 6. What TLA+ Will NOT Catch

- **Performance bugs**: TLA+ models correctness, not latency. The rate-limiting
  and backpressure tuning requires benchmarking, not formal verification.
- **Serialization bugs**: Span serialization/deserialization correctness is better
  tested with property-based tests (ScalaCheck / Hypothesis).
- **OTel SDK internal bugs**: We model the SDK as a black box. If the SDK's own
  `forceFlush()` is broken, TLA+ won't find it.
- **Network-level failures**: We model RPC as reliable-or-fail, not Byzantine.
  Real network issues (partial sends, duplicate delivery) need integration tests.

---

## 7. Next Steps

1. Run TLC on the four specs in this directory
2. If SpanLifecycle finds an orphan-span trace, add defensive `endSpan` in
   `StageSpanHandler.onStageCompleted` for stages whose parent job already ended
3. If ShutdownOrdering finds a flush-after-close trace, add an explicit
   barrier between span flush and SDK shutdown
4. Use counterexample traces to write targeted unit tests
