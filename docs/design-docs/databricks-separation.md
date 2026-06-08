# Design: Databricks as Add-On Layer

## Decision

Separate all Databricks-specific logic from the core SDK setup so the project works
out-of-the-box on OSS Spark with any OTLP endpoint.

## Core belief

The library should initialize successfully on any Spark deployment with zero Databricks
dependencies. Databricks support enhances the experience (auto-endpoint, native auth,
resource attributes) but is never required.

## Implementation

- `databricks/DatabricksDetector` — environment detection, resource attributes, endpoint
  auto-resolution, compute type fingerprinting
- `databricks/DatabricksAuthResolver` — native auth via DBUtils token or SDK credential chain
- `OtelSetup` — thin orchestrator that calls into Databricks modules only when detected
- `auth/StaticTokenAuthProvider` — simple bearer token for OSS Spark users

## Invariants

- `OtelSetup.createWithConf` never directly references Databricks SDK classes
- All Databricks SDK calls are wrapped in `try/catch ClassNotFoundException`
- OSS Spark users can configure auth via `spark.otel.auth.token` (no SDK needed)
- The `databricks/` package has no reverse dependencies on `trace/`, `task/`, or `metrics/`
