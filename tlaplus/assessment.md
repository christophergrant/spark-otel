# Unified TLA+ Assessment

**Project:** otel-spark-listener (JVM + Python)
**Date:** 2026-03-14
**Sources:** claude assessment (component inventory, risk ranking) + codex assessment (JVM queue, Python session, SDP findings)

---

## 1. Executive Summary

The otel-spark-listener is a distributed telemetry system spanning a Spark driver JVM, multiple executor JVMs, and a Python process. Nine TLA+ specs cover the concurrency and lifecycle risks identified across both assessments:

- **Span lifecycle** (create/end under concurrent Spark events, shutdown forcing)
- **Shutdown ordering** (6-component drain-flush-close sequence, dual triggers)
- **Executor-to-driver transfer** (RPC with bounded buffer, drop accounting)
- **Python instrumentation** (lock-guarded patching with Classic/Connect session state)
- **JVM listener lifecycle** (init, bounded queue, flush-after-AppEnd)
- **SDP buffering** (bounded per-update events, LRU eviction)
- **Completed stage cache** (dual-index bounded cache, eviction consistency)
- **Late-bind trace context** (rebindSqlSpan race with endSqlSpan)
- **Job tracking eviction** (hypothetical bounded jobSpans with stall-aware eviction)

---

## 2. Component Inventory

### 2.1 JVM — Driver Side

| Component | Concurrency Pattern | Risk | Covered By |
|-----------|-------------------|------|------------|
| OtelEventProcessor | @volatile + AtomicBoolean shuttingDown; bounded event queue | HIGH | JvmListenerLifecycle, ShutdownOrdering |
| SpanManager | ConcurrentHashMap active spans; @volatile activeTracer | HIGH | SpanLifecycle, CompletedStageCache, LateBindTraceContext |
| JobSpanHandler | ConcurrentHashMap jobSpans; span create/end by jobId | MEDIUM | SpanLifecycle, JobTrackingEviction |
| StageSpanHandler | ConcurrentHashMap stageSpans; stage-to-job parent linking | MEDIUM | SpanLifecycle, CompletedStageCache |
| OtelSetup | AtomicBoolean shutdownHookRegistered; one-shot init | MEDIUM | ShutdownOrdering (shutdown portion) |
| DriverSpanReceiver | AtomicLong counters; receives spans from executors via RPC | HIGH | ExecutorSpanTransfer |
| HostMetricsPlugin | @volatile recorder/scheduler; ScheduledExecutorService | MEDIUM | ShutdownOrdering (shutdown portion) |

### 2.2 JVM — Executor Side

| Component | Concurrency Pattern | Risk | Covered By |
|-----------|-------------------|------|------------|
| OtelTaskPlugin | @volatile tracer/enabled; per-task init | HIGH | (not separately modeled — init-once subsumed by Python model) |
| RpcSpanExporter | AtomicLong dropped/lastWarnLog; CAS rate limiting | HIGH | ExecutorSpanTransfer |

### 2.3 Python

| Component | Concurrency Pattern | Risk | Covered By |
|-----------|-------------------|------|------------|
| auto.py | threading.Lock + global _instrumented; monkey-patches SparkSession | MEDIUM | PythonLifecycle |
| connect.py | Singleton _installed, _original_channel globals | MEDIUM | PythonLifecycle (Connect mode) |
| sdp.py | Bounded deque per update; dropped counter | LOW | PythonSdpBuffer |

---

## 3. Deduplicated Findings

### Finding 1: Span handler idempotency under duplicate events (claude)

Spark fires duplicate job/stage completion events under AQE re-optimization and speculative execution. The handler must be idempotent — `ConcurrentHashMap.remove()` returns null on second call, gating the `span.end()` call.

**Spec:** SpanLifecycle — `DuplicateJobEnd`/`DuplicateStageEnd` actions model this. The `handlerEndCount` variable (fix) distinguishes handler-level ends from raw event deliveries.

### Finding 2: JVM final-flush depends on bounded queue acceptance (codex)

If the listener queue is saturated when `AppEnd` arrives, the event is dropped. The JVM shutdown hook is the backstop, but long-running drivers can defer final export until process exit.

**Spec:** JvmListenerLifecycle — `DropOnOverflow` models this. `AppEndRequiresFlushRequest` is an invariant.

### Finding 3: Python Connect is process-singleton (codex)

`connect.py` keeps singleton globals (`_installed`, `_original_channel`, `_sdk_state`). Session replacement is supported but concurrent independent Connect sessions are not.

**Spec:** PythonLifecycle — `ConnectOwnership` invariant and `interceptorDepth <= 1`.

### Finding 4: SDP assumes serialized callback delivery (codex)

`SdpEventHandler` mutates `_pending_updates` without explicit locking. Safe under single-threaded hook delivery, but would break under parallel delivery.

**Spec:** PythonSdpBuffer — models serialized delivery (no concurrent Receive actions for same update).

### Finding 5: Shutdown ordering requires flush-before-close (claude)

The OTel SDK must flush before exporters close. The `shuttingDown` AtomicBoolean, `running` volatile, and flush-with-timeout patterns are defensive code suggesting past ordering bugs.

**Spec:** ShutdownOrdering — `FlushBeforeClose` and `NoExportAfterClose` invariants.

### Finding 6: Completed stage cache eviction consistency (new)

The dual-index cache (`completedStageSpanContexts` + `completedStageOrder` + `latestStageSpanContext`) must maintain consistency during concurrent eviction. If `latestStageSpanContext` points to an evicted entry, span links for retry/shuffle dependencies break silently.

**Spec:** CompletedStageCache — `LatestConsistent` invariant checks that the latest index is at least the max attempt in the cache.

### Finding 7: rebindSqlSpan race with endSqlSpan (new)

`rebindSqlSpan()` reads the span from `sqlSpans`, ends it, creates a new span, and puts it back. If `endSqlSpan()` runs concurrently, the sequence can double-end the original span and orphan the replacement.

**Spec:** LateBindTraceContext — models the interleaving with `NoDoubleEnd` and `NoLostSpans`.

### Finding 8: Unbounded jobSpans under lost events (new)

`jobSpans` is a `ConcurrentHashMap[Int, Span]` with no eviction. If `endJobSpan()` is never called (lost event, crashed executor), the entry leaks forever on long-running clusters.

**Spec:** JobTrackingEviction — models a hypothetical bounded variant with stall-aware eviction.

---

## 4. Gap Analysis

### Covered gaps (new specs)

| Gap | Spec | Risk |
|-----|------|------|
| Completed stage cache consistency | CompletedStageCache | MEDIUM — silent broken span links |
| rebindSqlSpan / endSqlSpan race | LateBindTraceContext | HIGH — double-end + orphan spans |
| Unbounded jobSpans leak | JobTrackingEviction | LOW — speculative defense |

### Remaining uncovered

| Gap | Risk | Why not modeled |
|-----|------|-----------------|
| OtelTaskPlugin lazy init race on first task | MEDIUM | Single volatile write; CAS-like — low TLA+ value |
| HostMetricsRecorder @volatile lastSnapshot read-modify-write | LOW | ScheduledExecutorService serializes; unlikely overlap |
| Python udf.py LRU counter map eviction under contention | MEDIUM | Requires counter arithmetic model; future work |
| Python-JVM diamond dependency (SQL traced by both) | LOW | Correctness depends on parent-child linking, not concurrency |

---

## 5. Risk Ranking

| Priority | Spec | Risk | Rationale |
|----------|------|------|-----------|
| **P1** | SpanLifecycle | HIGH | Core correctness — orphaned/double-ended spans corrupt telemetry |
| **P1** | ShutdownOrdering | HIGH | Data loss — flush-after-close loses all buffered telemetry |
| **P1** | ExecutorSpanTransfer | HIGH | Drop accounting — silent data loss across executor/driver boundary |
| **P1** | LateBindTraceContext | HIGH | Race condition — concurrent rebind/end produces orphan spans |
| **P2** | PythonLifecycle | MEDIUM | Correctness — double-patching or stacked interceptors |
| **P2** | CompletedStageCache | MEDIUM | Silent degradation — broken span links on cache eviction |
| **P2** | JvmListenerLifecycle | MEDIUM | Reliability — AppEnd dropped under queue saturation |
| **P3** | PythonSdpBuffer | LOW | Bounded memory — correct by construction |
| **P4** | JobTrackingEviction | LOW | Speculative — no eviction exists today, models a defensive design |

---

## 6. What TLA+ Will NOT Catch

- **Performance bugs**: TLA+ models correctness, not latency. Rate-limiting and backpressure tuning requires benchmarking.
- **Serialization bugs**: Span serialization/deserialization is better tested with property-based tests (ScalaCheck / Hypothesis).
- **OTel SDK internal bugs**: We model the SDK as a black box.
- **Network-level failures**: We model RPC as reliable-or-fail, not Byzantine.
- **Exact OTLP retries, token refresh timing, or HTTP/gRPC wire semantics**.

---

## 7. Next Steps

1. **Run TLC** on all 9 specs (see [README.md](README.md) for commands)
2. If **LateBindTraceContext** finds a double-end trace, add synchronization in `rebindSqlSpan()` (e.g., `sqlSpans.compute()` instead of get/put)
3. If **CompletedStageCache** finds a `LatestConsistent` violation, consider using `computeIfPresent` for atomic eviction
4. If **SpanLifecycle** finds an orphan-span trace, add defensive `endSpan` in `StageSpanHandler` for stages whose parent job already ended
5. Use counterexample traces to write targeted unit tests
6. **Future work**: Model Python udf.py LRU eviction under contention (P2 gap)
