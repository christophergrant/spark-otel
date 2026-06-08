# Design: Executor-Side Task Spans

## Decision

Create real task spans on executor JVMs using Spark's `ExecutorPlugin` API, giving
accurate wall-clock timing instead of driver-observed timestamps.

## Problem

Driver-side `SparkListenerTaskEnd` timestamps reflect when the driver *heard about*
the task completing, not the actual executor execution time. This can be skewed by
network latency and event queue delays.

## Solution

`OtelTaskPlugin` implements `SparkPlugin`:
- `TaskDriverPlugin`: resolves config, passes via `extraConf` map, handles trace context RPC
- `TaskExecutorPlugin`: creates spans in `onTaskStart/onTaskSucceeded/onTaskFailed` callbacks

Task spans are parented under stage spans via RPC (one call per stage, cached via
`TraceContextCache`). Spans use `ThreadLocal` storage since task callbacks run on the
same thread as the task.

## Coexistence

- When `spark.otel.executor.spans.enabled=true`, driver-side `TaskSpanEmitter` is suppressed
- Driver-side `TaskLogEmitter` continues (always useful for log correlation)
- Both sources are tagged with `spark.task.source` = `"driver"` or `"executor"`

## Why not ByteBuddy

Spark's `ExecutorPlugin` API provides `onTaskStart/onTaskSucceeded/onTaskFailed` callbacks
with real executor timing. No bytecode manipulation needed. Simpler to maintain and debug.

## Activation

```
spark.plugins=com.databrickslabs.otel.spark.executor.OtelTaskPlugin
spark.otel.executor.spans.enabled=true
```
