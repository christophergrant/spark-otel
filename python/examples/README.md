# Python Examples

This directory has three example tracks:

- [Simple Workloads](simple_workloads/README.md): copy-paste snippets for
  notebooks, jobs, Serverless / Spark Connect, streaming, SDP, Model Serving,
  and open-source Spark.
- [Databricks](databricks/README.md): Python telemetry from Databricks
  Serverless CPU, Serverless GPU / AI, Model Serving, Serverless SDP, and Apps
  routed to the same Unity Catalog OTLP tables.
- [Open Source](open_source/README.md): open-source Spark telemetry exported
  to a generic OTLP collector, vendor endpoint, or local observability stack.

The Databricks examples use `catalog` / `schema` table routing. The open source
examples use `OtelConfig.for_otel_endpoint(...)` with explicit OTLP endpoint,
protocol, headers, and transport settings.
