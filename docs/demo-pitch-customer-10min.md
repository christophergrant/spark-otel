# Customer 10-Minute Demo Pitch

## Goal

Show that `spark-otel` helps teams answer three questions fast:

1. What failed?
2. Where did it fail?
3. Was it code shape, cluster pressure, or both?

## Minute 0-1

Set the frame:

`spark-otel` exports traces, logs, and metrics from Spark into a queryable form. You do not start from raw cluster logs anymore. You start from the hot operation and pivot outward.

## Minute 1-4: Python First

Start with the Python failure demo:

- no JVM listener
- pure Python setup
- intentional Arrow UDF failure
- failed span
- correlated Python log lines
- Python counters and histograms

Message:

You can get useful observability before making cluster-level changes.

## Minute 4-8: JVM Depth

Move to the classic-cluster JVM demo:

- skewed join
- spill-heavy aggregation
- hot stage span
- task-level spill, shuffle, and GC
- correlated driver logs
- host metrics and JVM diagnostics

Message:

When the issue is deep Spark behavior, the JVM path gives you the full execution hierarchy and the operational evidence to match it.

## Minute 8-9

Contrast the two modes:

- Python path: fastest adoption, notebook and UDF visibility, low friction
- JVM path: deepest runtime detail, classic-cluster forensics, full hierarchy

## Minute 9-10

Close with the customer value:

You shorten triage time, reduce blind log hunting, and get a cleaner handoff between data engineers, platform teams, and support because everyone is looking at the same trace, log, and metric context.
