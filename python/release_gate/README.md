# Serverless Release Gate

This bundle runs the Python release gate entirely on Databricks serverless
compute using the candidate `pyspark-otel` wheels.

It validates:

- table creation against the target catalog and schema
- explicit serverless instrumentation and export
- Databricks Serverless autostart via the companion startup wheel
- pure autostart from an enforced base-environment style dependency set, with
  no workload calls to OTel setup APIs
- UDF trace-context propagation (`pandas_udf`, `mapInPandas`, `applyInArrow`)
- fail-fast behavior for broken OTLP endpoint configuration
- final persisted telemetry markers in the configured UC tables
- optionally, the SDP Python event-handler/export path with persisted SDP span,
  log, and metric markers
- optionally, direct CloudWatch OTLP log export from Serverless using a Unity
  Catalog service credential

## Layout

- `databricks.yml`: bundle definition for the release-gate job
- `gates.json`: machine-readable gate manifest used by
  `python scripts/summarize_release_gates.py`; each gate declares required
  inputs, expected outputs, and marker fields
- `src/00_prepare.py`: creates the schema and OTLP tables
- `src/01_manual_export.py`: explicit `instrument()` serverless validation
- `src/02_autostart.py`: startup-wheel validation without explicit user-code instrumentation
- `src/03_udf_propagation.py`: UDF trace-context propagation checks
- `src/04_fail_fast.py`: expected failure path for bad endpoint configuration
- `src/05_verify.py`: final persisted-telemetry assertions and optional cleanup
- `src/06_forked_export.py`: forked-process exporter validation
- `src/07_sdp_python_validation.py`: opt-in SDP Python validation using synthetic
  SDP events and persisted OTLP table checks
- `src/08_pure_autostart_workload.py`: plain Python/Spark workload; imports no
  `pyspark_otel`, `opentelemetry`, or release-gate helper code
- `src/09_verify_pure_autostart.py`: separate-task backend verification for the
  pure-autostart notebook, Python script, and Python wheel workloads
- `src/10_pure_autostart_script.py`: plain `spark_python_task` workload that
  creates its own Spark session and imports no OTel setup APIs
- `src/11_simplest_python_entrypoints.py`: simplest `destination="catalog.schema"`
  checks for Python entrypoints
- `src/12_simplest_streaming.py`: simplest `instrument_streaming(..., destination=...)`
  check
- `src/13_simplest_sdp.py`: simplest `instrument_sdp(..., destination=...)`
  check using synthetic SDP lifecycle events for fast CI
- `src/14_simplest_classic_jvm.py`: simplest Classic JVM listener check using
  `spark.otel.databricks.destination`
- `src/15_cloudwatch_logs.py`: direct CloudWatch OTLP Logs check using a
  Databricks service credential
- `src/16_console_e2e.py`: focused stdout console exporter smoke
- `src/init_classic_jvm.sh`: Classic job-cluster init script that installs the
  listener assembly JAR before Spark starts
- `packages/release_gate_workloads/`: minimal Python wheel task workload package
- `src/gate_common.py`: shared helpers for parameters, markers, SQL polling, and JSON output

## Runtime Inputs

The controller script passes these as job parameters:

- `catalog`
- `schema`
- `traces_table`
- `logs_table`
- `metrics_table`
- `release_id`
- `verify_timeout_seconds`
- `verify_poll_seconds`
- `fail_fast_max_seconds`
- `cleanup_on_success`

The bundle itself takes deploy-time variables for the serverless environment
dependencies:

- `artifact_volume_path`
- `pyspark_wheel_name`
- `startup_wheel_name`
- `workload_wheel_name`
- `jvm_listener_jar_name`
- `classic_init_script_name`
- `classic_spark_version`
- `classic_node_type_id`
- `classic_destination`
- `classic_service_name`
- `classic_otlp_endpoint`
- `classic_auth_client_id_ref`
- `classic_auth_client_secret_ref`

## Controller

Use [`scripts/run_serverless_release_gate.py`](../../scripts/run_serverless_release_gate.py)
to:

1. build or locate the candidate wheels
2. upload them to a UC volume
3. deploy this bundle
4. run the release-gate job with a unique `release_id`

The GitHub workflow in `.github/workflows/serverless-release-gate.yml` wraps the
same controller for CI/CD use.

For the fast simplest-config Databricks E2E path, use the repo wrapper:

```bash
scripts/run-databricks-e2e.sh
```

It defaults to profile `zerobus-sp`, catalog `my_catalog`, schema
`otel_simplest_e2e`, and the `simplest` bundle job. That job runs the
Python/Serverless tasks and the Classic JVM listener task after one shared table
prep step. Override with `DATABRICKS_CONFIG_PROFILE`, `OTEL_TEST_CATALOG`,
`OTEL_TEST_SCHEMA`, `SPARK_OTEL_CLASSIC_SPARK_VERSION`,
`SPARK_OTEL_CLASSIC_NODE_TYPE_ID`, `SPARK_OTEL_CLASSIC_OTLP_ENDPOINT`,
`SPARK_OTEL_CLASSIC_AUTH_SECRET_SCOPE`, or normal controller flags. The
controller stages Classic JVM OAuth credentials from the selected CLI profile
into Databricks secrets and passes only secret references to the job.

Use `--gates` to select the bundle jobs:

- `--gates serverless`: core serverless release gate
- `--gates serverless-forked`: forked-process exporter check
- `--gates simplest`: smallest public setup paths to UC OTLP tables, including
  Serverless Python and Classic JVM, run as parallel Databricks job tasks
- `--gates pure-autostart`: enforced base-environment style check for notebook,
  Python script, and Python wheel tasks
- `--gates sdp`: Python-only SDP event handler/export check
- `--gates cloudwatch`: direct CloudWatch OTLP Logs check. Requires
  `--cloudwatch-service-credential`; defaults to AWS region `us-west-2` and log
  group `/databricks/pyspark-otel/aws-sandbox`.
- `--gates all`: all core release gates except the opt-in CloudWatch check

For a full customer-style setup from a repo zip, including AWS IAM roles, Unity
Catalog credentials, a baked CloudWatch startup wheel, and Serverless base
environment validation, see
[`docs/cloudwatch-logs-e2e.md`](../docs/cloudwatch-logs-e2e.md).

The SDP gate is intentionally opt-in because it is a Python-only check: it validates
`instrument_sdp()` setup, event handling, SDK export, parent-child SDP trace
shape, and UC persistence from Databricks serverless, but it does not create a
Databricks pipeline or prove that the backend `pyspark.pipelines.on_event_hook`
produced events.

## Pure Autostart

The `pure-autostart` gate builds the companion startup wheel with a per-run
`databricks_serverless_otel_startup_config` module baked into the wheel. The
notebook and Python script workload environments declare only:

- `${var.artifact_volume_path}/${var.pyspark_wheel_name}`
- `${var.artifact_volume_path}/${var.startup_wheel_name}`

The Python wheel workload adds only its workload wheel:

- `${var.artifact_volume_path}/${var.workload_wheel_name}`

The workload notebook uses only `logging` and `spark.sql()` calls. The Python
script and wheel task create a Spark session with `SparkSession.builder.getOrCreate()`.
None of the workloads call `instrument()` or any other
OTel setup API. A separate verification task queries the configured UC OTel
tables and requires persisted spans and logs for all three workload shapes,
automatic operation metrics, non-empty span trace IDs, and
`databricks.compute.type = serverless` resource attributes.
