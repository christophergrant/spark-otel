# SECURITY.md

## Security Posture
This project exports runtime telemetry data and therefore must treat credentials, endpoint routing, and data content as sensitive.

## Credential Handling
- Preferred Databricks path: native auth resolution (no hardcoded secrets in code).
- Explicit OAuth path uses `spark.otel.auth.client.id` and `spark.otel.auth.client.secret`.
- Static token path exists for OSS use (`spark.otel.auth.token`) and should be used carefully.
- Never commit secrets in Spark configs, tests, or docs.

## Data Handling
- Telemetry may include SQL text, table names, runtime metadata, host metrics, and stack traces (if diagnostics enabled).
- Treat exported tables/log streams as potentially sensitive operational data.
- Limit diagnostics (`diag.*`) to least-needed scope in production.

## Header and Routing Controls
- UC table routing via `X-Databricks-UC-Table-Name` must map to authorized targets.
- Extra exporter headers from `spark.otel.exporter.otlp.headers` should be reviewed for secret spillage.

## Security Checklist for Changes
1. No secrets in source, tests, or benchmark configs.
2. Auth path precedence remains explicit and documented.
3. New attributes/log fields reviewed for PII/secrets exposure risk.
4. Failure logs do not leak credential values.
