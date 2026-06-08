# Optional Dependencies

The base package is intentionally small. It includes the OpenTelemetry API/SDK
and the HTTP OTLP exporter, but not Spark, Databricks Connect, Databricks SDK,
gRPC export, or vendor-specific exporters.

Use extras by runtime:

| Need | Install extra | Why |
| --- | --- | --- |
| Local OSS PySpark validation | `pyspark-otel[spark]` | Adds `pyspark` for local integration tests and examples. |
| Databricks Serverless or Spark Connect | `pyspark-otel[connect]` | Adds `databricks-connect` and `databricks-sdk`. |
| Native Databricks auth helpers | `pyspark-otel[databricks]` | Adds `databricks-sdk` without Spark Connect. |
| gRPC OTLP export | `pyspark-otel[grpc]` | Adds the OTLP gRPC exporter. |
| ZeroBus fan-out export | `pyspark-otel[zerobus]` | Adds the Databricks ZeroBus ingest SDK. |
| All optional exporters | `pyspark-otel[all-exporters]` | Adds gRPC and ZeroBus exporter dependencies. |
| Full local development | `pyspark-otel[all]` | Adds Databricks SDK plus optional exporters. |

Missing optional dependencies should use the shared
`pyspark_otel._optional_deps` wording for skips, warnings, and validation
errors, not raw `ImportError` text from user-facing APIs.

The generated source of truth is
[`docs/generated/config-reference.md`](generated/config-reference.md).
