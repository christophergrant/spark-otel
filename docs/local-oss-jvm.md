# Local OSS JVM Validation

Use this loop before changing JVM listener/export behavior. It runs OSS Spark locally, sends OTLP to a local collector, and checks that Spark still behaves like Spark: queries finish, event logs are written, natural driver/executor Log4j logs still reach existing appenders, and JVM metrics/logs/traces are exported.

## Stack

The local stack lives in `docker/local-otel/`:

- `otelcol` receives OTLP on `127.0.0.1:4317` and `127.0.0.1:4318`.
- VictoriaMetrics receives metrics at `/opentelemetry/v1/metrics`.
- VictoriaLogs receives logs at `/insert/opentelemetry/v1/logs`.
- VictoriaTraces receives traces at `/insert/opentelemetry/v1/traces`.
- The collector also writes received payloads to `docker/local-otel/data/otelcol/` so validation can grep for expected Spark signal names and log markers.

## Commands

Run the complete local JVM gate:

```bash
make validate-local-oss-jvm
```

Run the combined local PySpark + JVM e2e gate:

```bash
make validate-local-oss-e2e
```

Run pieces manually:

```bash
make local-otel-up
make jvm-local-oss-smoke
make jvm-local-oss-fidelity
make jvm-local-perf
make local-otel-down
```

Useful overrides:

```bash
OTEL_ENDPOINT=http://127.0.0.1:4318 make jvm-local-oss-smoke
SPARK_OTEL_PERF_MAX_OVERHEAD_PCT=50 make jvm-local-perf
PYTHON_BIN=/path/to/local-pyspark-python make validate-local-oss-e2e
SPARK_OTEL_SKIP_STACK=1 OTEL_ENDPOINT=http://collector:4318 ./scripts/run-local-oss-jvm-validation.sh
SPARK_OTEL_SKIP_STACK=1 OTEL_ENDPOINT=http://collector:4318 ./scripts/run-local-oss-e2e-validation.sh
```

The smoke suite is tagged `com.databrickslabs.otel.spark.tags.ManualOtlp`. `make test-jvm` excludes that tag by default; `make jvm-local-oss-smoke` and the full validation script set `SPARK_OTEL_RUN_LOCAL_OTLP_SMOKE=1` to run it.

## What It Proves

`LocalOssOtlpSmokeSuite` starts `local[2]` OSS Spark with:

- `spark.extraListeners=com.databrickslabs.otel.spark.OtelSparkListener`
- `spark.sql.queryExecutionListeners=com.databrickslabs.otel.spark.OtelQueryExecutionListener`
- `spark.plugins=com.databrickslabs.otel.spark.OtelLogPlugin`
- traces, logs, metrics, task logs, Log4j forwarding, and Spark event logging enabled

It asserts:

- a normal SQL query and local task job return expected results
- existing root Log4j appenders still receive driver and executor log markers
- Spark event log files are written and non-empty

`LocalOssOtlpFidelitySuite` runs a deterministic local Spark app and treats the Spark event log as the source of truth. It replays the event log, reads the collector's decoded OTLP JSONL export, and queries VictoriaMetrics, VictoriaLogs, and VictoriaTraces for the same unique run.

It asserts:

- event-log job, stage, task, and SQL execution IDs match exported spans
- SQL -> job -> stage parent-child trace structure is preserved
- job, stage, and task metric counts and duration/GC sums match event-log values
- task logs match event-log task IDs, and natural driver/executor Log4j markers reach both existing appenders and OTLP logs
- Victoria backends contain the same run, metric names, log markers, and trace operations

`tests/test_local_oss_pyspark_jvm_e2e.py` starts local PySpark with the JVM listener assembly JAR attached, plus a test-only JVM helper class for executor Log4j markers. It enables Python instrumentation and JVM listener export against the same local OTLP endpoint.

It asserts:

- Python `traced_spark` and auto-created Python Spark spans are in the same trace as JVM SQL/job/stage/task spans
- JVM SQL spans have a Python span as the direct parent and descend from the explicit Python parent span
- event-log job, stage, task, and SQL execution IDs match decoded OTLP spans
- JVM job/stage/task metrics match event-log counts and duration/GC sums
- Python custom metrics and Python driver logs are exported
- JVM driver and executor Log4j markers are exported
- Victoria backends contain the same run across metrics, logs, and traces

`OtelExportE2ESuite` uses an in-process OTLP HTTP collector and decodes protobufs, asserting:

- trace export includes `sql.query`, `spark.job`, and `spark.stage`
- metrics export includes `spark.job.duration`, `spark.task.duration`, and related JVM metrics
- log export includes application, task, driver Log4j, and executor Log4j records
- Spark event logs and natural appenders still work while OTel setup is enabled

`LocalPerfBench` compares baseline Spark against `logs`, `hybrid`, and `full` task modes. The default gate fails only on severe local overhead (`SPARK_OTEL_PERF_MAX_OVERHEAD_PCT=100`) because laptop runs are noisy. Tighten the threshold when running on a stable host.
