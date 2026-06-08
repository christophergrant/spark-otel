# Demos

This directory contains short storyboards for presenting `spark-otel`.

For runnable Databricks examples, use the maintained bundle in
[python/examples/databricks](../python/examples/databricks). It covers Python
logs and spans, SDP/Lakeflow pipelines, Databricks Apps, and Model Serving.

## Storyboards

| Demo | Runtime | Focus |
| --- | --- | --- |
| [Python Failure Forensics](python_failure_forensics/README.md) | Databricks serverless or notebook compute | Python logs, spans, UDF wrapper telemetry, and trace correlation |
| [SDP Pipeline Status](sdp_pipeline_status/README.md) | SDP / DLT / Lakeflow pipelines | Pipeline update spans, flow metrics, and dashboard-ready telemetry |
| [JVM Incident War Room](jvm_incident_war_room/README.md) | Classic Databricks clusters | SQL -> job -> stage -> task forensics plus host and JVM evidence |
