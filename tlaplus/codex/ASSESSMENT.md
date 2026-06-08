# TLA+ Assessment

This assessment models the highest-risk control paths in the repo rather than
every telemetry attribute or exporter detail.

## Modeled invariants

JVM:
- Listener-bus work is non-blocking; overload becomes bounded drop, not backpressure.
- The dedicated listener queue never exceeds capacity.
- Initialization has three stable outcomes: initialized, degraded/disabled, or fail-fast crash.
- Once `AppEnd` is processed, flush is eventually requested and can complete.

Python auto/connect:
- Instrumentation is idempotent at the lifecycle level.
- Only one authoritative Connect interceptor exists per Python process.
- Re-instrumenting a replacement Connect session keeps interceptor depth at 1.
- Uninstrumenting clears patch/interceptor ownership.

Python SDP:
- Pending events are bounded per update.
- Overflow drops oldest buffered events and increments a per-update dropped counter.
- Terminal updates emit a trace and clear buffered state.

## Findings

1. JVM final-flush behavior depends on `AppEnd` being accepted into the bounded listener queue.
If the queue is saturated, `OtelSparkListener` drops the incoming event rather than evicting old work. That preserves earlier hierarchy-building events, but it also means the explicit `onApplicationEnd` flush path can be skipped. In practice the JVM shutdown hook in `OtelSetup` is the backstop, so short-lived jobs are fine, but long-lived driver processes can defer final export until process exit.

2. Python Connect instrumentation is process-singleton by design.
`python/pyspark_otel/auto.py` keeps a single `_instrumented_session_id`, and `python/pyspark_otel/connect.py` keeps singleton `_installed`, `_original_channel`, `_original_stub`, and `_sdk_state` globals. The modeled invariant is "at most one active authoritative Connect session per process". Session replacement is supported; concurrent independent Connect sessions are not.

3. SDP favors bounded memory over complete causal history.
`SdpEventHandler` uses a bounded deque per update and records only an aggregate dropped count on the eventual root span. That is the right availability tradeoff, but under very noisy updates the reconstructed trace can become semantically partial even though the root span still exports successfully.

4. The SDP buffering path implicitly assumes serialized callback delivery.
The current implementation mutates `_pending_updates` and `_dropped_pending_events` without explicit locking. That is acceptable if the hook is invoked on one thread, which is likely the current runtime contract. If Databricks ever parallelizes hook delivery, the model would need a synchronization state and the implementation would need locks around buffer mutation.

## What I did not model

- Exact OTLP exporter retries, token refresh timing, or HTTP/gRPC wire semantics.
- Spark SQL/job/stage/task identity details inside `SpanManager`.
- Executor plugin RPC reconstruction.
- UDF tracing internals.

The models are meant to guard lifecycle regressions and concurrency assumptions, not replace the existing JVM/Python unit and integration suites.
