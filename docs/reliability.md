# RELIABILITY.md

## Reliability Objectives
- Do not block Spark shared listener queue with telemetry work.
- Keep telemetry exporters bounded (batch queues and timeouts).
- Ensure startup fails fast on invalid OTLP/auth config when validation is enabled.

## Reliability Mechanisms in Code
- Dedicated listener bus queue: `OtelSparkListener` + `OtelEventProcessor.QueueName`.
- Batched exporters with tunables:
  - `spark.otel.bsp.schedule.delay`
  - `spark.otel.bsp.export.timeout`
  - `spark.otel.bsp.max.queue.size`
  - `spark.otel.exporter.otlp.timeout`
- Adaptive task span sampling and per-stage span cap.
- Shutdown hook force flush for runtimes where app-end hooks are unreliable.

## Known Failure Modes
- Endpoint/auth mismatch at startup when validation enabled.
- Token/auth refresh failures causing export drop after startup.
- Backpressure under extreme task throughput in `full` task span mode.
- Runtime differences between classic Spark and Spark Connect/SDP paths.

## Operational Runbook
1. Verify startup log line for OTel SDK initialization.
2. Check endpoint and auth config (`spark.otel.*`).
3. Temporarily reduce signal volume (`task.mode=logs`, disable optional plugins).
4. Increase batch queue/timeout tuning only after confirming network/backend behavior.
5. For Databricks, verify UC table header routing and write permissions.
