# Internal 3-Minute Demo Pitch

## Open

`spark-otel` is now two products, not one:

1. a deep JVM classic-cluster path for Spark war rooms
2. a low-friction Python path for notebooks, UDFs, Connect, and serverless-style adoption

## What We Show

The JVM demo proves we can move from a bad query to the exact bad stage, the bad tasks, the correlated driver logs, and the host metrics without leaving one telemetry plane.

The Python demo proves we can do useful observability without the listener path at all: Python spans, correlated logs, UDF wrapper spans, and Python metrics.

## Why It Matters

This gives FE a ladder:

- start with the Python path when the customer wants zero cluster surgery
- escalate to the JVM path when the problem is spill, skew, shuffle, GC, or executor behavior

That makes `spark-otel` easier to land and harder to dismiss.

## Demo Order

Lead with Python when the room is product or field-heavy.

Lead with JVM when the room is performance or platform-heavy.

## Close

The core message is:

`spark-otel` turns Spark troubleshooting from “collect evidence manually” into “trace, pivot, prove.”
