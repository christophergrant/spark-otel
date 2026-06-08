# Release Validation

Release gates are opt-in. Normal `make test-jvm` and Python unit tests stay fast.

## Command Matrix

| Compute path | Command | Validates |
|---|---|---|
| Local OSS preflight | `make validate-release-local` | Local otelcol + Victoria, JVM event-log fidelity, PySpark + JVM e2e, `make test-jvm`, focused local Python integration |
| Databricks Classic | `make validate-release-databricks-classic` | JVM listener spans/logs/metrics, SQL -> job -> stage -> task hierarchy, SQL execution IDs, Python parent span propagation, UDF propagation, UC backend ingestion |
| Spark Connect to Classic | `make validate-release-databricks-connect` | Connect client span, Python parent span propagation into remote JVM SQL/job/stage/task spans, SQL execution IDs, JVM logs/metrics, UC backend ingestion |
| Databricks Serverless | `make validate-release-databricks-serverless` | Python spans/logs/metrics, autostart package, UDF propagation, fail-fast behavior, forked export, UC backend ingestion |
| Databricks Serverless pure autostart | `make validate-release-databricks-serverless-pure-autostart` | Enforced base-environment style dependency setup with only the Python SDK wheel and companion startup wheel in the workload environment; no workload OTel setup calls; spans/logs/metrics and serverless resource rows in UC |
| SDP Python surface | `make validate-release-databricks-sdp` | `instrument_sdp()` setup, event handling, SDP spans/logs/metrics, parent-child SDP trace structure, UC backend ingestion |
| Full release gate | `make validate-release-all` | Runs every row above |

## Databricks Inputs

Classic and Connect gates require a preconfigured Classic cluster with the JVM listener assembly installed and writing to the configured UC tables:

```bash
export DATABRICKS_CONFIG_PROFILE=DEFAULT
export OTEL_TEST_CLUSTER_ID=<classic-cluster-id>
export DATABRICKS_WAREHOUSE_ID=<sql-warehouse-id>
export OTEL_TEST_TRACES_TABLE=<catalog.schema.otel_spans>
export OTEL_TEST_LOGS_TABLE=<catalog.schema.otel_logs>
export OTEL_TEST_METRICS_TABLE=<catalog.schema.otel_metrics>
```

Serverless and SDP bundle gates require a catalog for per-run telemetry tables and a UC Volume for staged wheels:

```bash
export SPARK_OTEL_RELEASE_CATALOG=<catalog>
export SPARK_OTEL_RELEASE_SCHEMA_PREFIX=otel_release_gate
export SPARK_OTEL_RELEASE_ARTIFACT_SCHEMA=otel_release_gate_artifacts
export SPARK_OTEL_RELEASE_ARTIFACT_VOLUME=wheels
```

The release-gate runner defaults to `SPARK_OTEL_RELEASE_BUNDLE_TARGET=direct` and `DATABRICKS_BUNDLE_ENGINE=direct`, so it does not download Terraform during deploy.

Optional controls:

```bash
export SPARK_OTEL_RELEASE_MODES=local,classic,connect,serverless,sdp
export SPARK_OTEL_RELEASE_ID=<release-or-sha>
export SPARK_OTEL_RELEASE_SKIP_BUILD=true
export SPARK_OTEL_RELEASE_CLEANUP_ON_SUCCESS=true
export SPARK_OTEL_RELEASE_BUNDLE_TARGET=direct
```

The pure-autostart gate is intentionally separate from the default Serverless
gate. It builds the companion startup wheel with a per-run
`databricks_serverless_otel_startup_config` module baked into the wheel, then
runs a plain workload environment whose dependency list contains only the
`pyspark-otel` wheel and the companion startup wheel. That models an enforced
Serverless base environment: administrators can enforce which wheels are
installed, while destination settings baked into the companion/wrapper wheel are
not editable from the user workload.

If a workspace only provides a default environment that users can override, the
startup wheel still works, but it is default-only rather than enforced. Treat
that as a weaker deployment mode.

The Databricks bundle controller can also be run directly:

```bash
python scripts/run_serverless_release_gate.py \
  --profile "$DATABRICKS_CONFIG_PROFILE" \
  --catalog "$SPARK_OTEL_RELEASE_CATALOG" \
  --gates all
```

`--gates serverless,sdp` runs the Python-only Databricks bundle checks without the local and Classic/Connect pytest gates.
Use `--gates pure-autostart` for the strict no-setup workload proof.
