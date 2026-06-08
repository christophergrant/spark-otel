"""Opt-in local OSS PySpark + JVM listener end-to-end validation."""

from __future__ import annotations

import json
import logging
import os
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.integration

_RUN_ENV = "SPARK_OTEL_RUN_LOCAL_OSS_E2E"
_JAVA_OPENS = (
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
)


def test_local_oss_pyspark_and_jvm_fidelity_gate():
    """Run PySpark with the JVM listener JAR and prove cross-runtime OTLP fidelity."""
    if os.getenv(_RUN_ENV, "").lower() not in {"1", "true", "yes"}:
        pytest.skip(f"set {_RUN_ENV}=1 to run the local OSS PySpark + JVM e2e gate")

    result = _run_workload()
    truth = result.truth
    signals = _eventually(lambda: _read_ready_signals(result), timeout_s=75)

    _assert_event_log_truth(truth, result.service_name)
    _assert_cross_runtime_traces(result, truth, signals)
    _assert_metrics(result, truth, signals)
    _assert_logs(result, truth, signals)

    victoria = _eventually(lambda: _read_ready_victoria(result), timeout_s=75)
    assert "spark_job_duration" in victoria.metrics_response
    assert "spark_task_duration" in victoria.metrics_response
    assert "spark_otel_local_e2e_python_rows" in victoria.metrics_response
    assert result.python_log_marker in victoria.logs_response
    assert result.jvm_driver_log_marker in victoria.logs_response
    assert result.jvm_executor_log_marker in victoria.logs_response
    assert result.service_name in victoria.trace_services_response
    assert "python.parent" in victoria.trace_operations_response
    assert "spark.collect" in victoria.trace_operations_response
    assert "sql.query" in victoria.trace_operations_response
    assert "spark.job" in victoria.trace_operations_response


def _run_workload() -> WorkloadResult:
    from opentelemetry import metrics
    from pyspark.sql import SparkSession

    from pyspark_otel.auto import instrument, uninstrument
    from pyspark_otel.config import OtelAuthConfig, OtelConfig, OtlpTransportConfig
    from pyspark_otel.context import inject_trace_context, traced_spark
    from pyspark_otel.log_export import configure_log_export
    from pyspark_otel.metric_export import configure_metric_export

    endpoint = os.getenv("OTEL_ENDPOINT", "http://127.0.0.1:4318")
    run_id = f"run-{time.time_ns()}"
    service_name = f"spark-otel-local-pyspark-jvm-e2e-{run_id}"
    repo_root = Path(__file__).resolve().parents[2]
    assembly_jar = Path(
        os.getenv(
            "SPARK_OTEL_JVM_ASSEMBLY_JAR",
            repo_root / "jvm" / "target" / "scala-2.13" / "otel-spark-listener-assembly.jar",
        )
    )
    test_classes = Path(
        os.getenv(
            "SPARK_OTEL_JVM_TEST_CLASSES",
            repo_root / "jvm" / "target" / "scala-2.13" / "test-classes",
        )
    )
    assert assembly_jar.is_file(), f"missing JVM listener assembly jar: {assembly_jar}"
    assert test_classes.is_dir(), f"missing JVM test helper classes: {test_classes}"

    event_log_dir_raw = os.getenv("SPARK_OTEL_E2E_EVENT_LOG_DIR", "").strip()
    if event_log_dir_raw:
        event_log_dir = Path(event_log_dir_raw).expanduser().resolve()
    else:
        import tempfile

        event_log_dir = Path(tempfile.mkdtemp(prefix="spark-otel-local-pyspark-jvm-event-log-")).resolve()

    classpath = os.pathsep.join([str(assembly_jar), str(test_classes)])
    java_options = " ".join(_JAVA_OPENS)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName(service_name)
        .config("spark.ui.enabled", "false")
        .config("spark.jars", str(assembly_jar))
        .config("spark.driver.extraClassPath", classpath)
        .config("spark.executor.extraClassPath", classpath)
        .config("spark.driver.extraJavaOptions", java_options)
        .config("spark.executor.extraJavaOptions", java_options)
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.dir", event_log_dir.as_uri())
        .config("spark.extraListeners", "com.databrickslabs.otel.spark.OtelSparkListener")
        .config("spark.sql.queryExecutionListeners", "com.databrickslabs.otel.spark.OtelQueryExecutionListener")
        .config("spark.plugins", "com.databrickslabs.otel.spark.OtelLogPlugin")
        .config("spark.otel.exporter.otlp.endpoint", endpoint)
        .config("spark.otel.exporter.otlp.protocol", "http/protobuf")
        .config("spark.otel.service.name", service_name)
        .config("spark.otel.connection.validate", "true")
        .config("spark.otel.traces.enabled", "true")
        .config("spark.otel.logs.enabled", "true")
        .config("spark.otel.metrics.enabled", "true")
        .config("spark.otel.task.mode", "full")
        .config("spark.otel.task.logs.sampling.rate", "1.0")
        .config("spark.otel.log.forwarding.enabled", "true")
        .config("spark.otel.log.level", "ERROR")
        .config("spark.otel.bsp.schedule.delay", "200")
        .config("spark.otel.bsp.export.timeout", "5000")
        .config("spark.otel.exporter.otlp.timeout", "5000")
        .config("spark.otel.metric.reader.interval", "500")
        .getOrCreate()
    )

    config = OtelConfig.for_otel_endpoint(
        endpoint=endpoint,
        protocol="http/protobuf",
        service_name=service_name,
        auth=OtelAuthConfig(mode="none"),
        transport=OtlpTransportConfig(timeout=5.0),
    )
    python_logger_name = "spark_otel.local_e2e.python"
    python_log_marker = f"spark-otel-local-e2e-python-log-{run_id}"
    jvm_driver_log_marker = f"spark-otel-local-e2e-jvm-driver-log-{run_id}"
    jvm_executor_log_marker = f"spark-otel-local-e2e-jvm-executor-log-{run_id}"
    python_trace_id = ""
    python_parent_span_id = ""

    try:
        instrument(spark, create_spans=True, config=config, validation="raise")
        configure_log_export(spark, config=config, logger_name=python_logger_name, level=logging.INFO)
        configure_metric_export(spark, config=config, export_interval_millis=500)

        logger = logging.getLogger(python_logger_name)
        logger.setLevel(logging.INFO)
        meter = metrics.get_meter("spark.otel.local_e2e")
        row_counter = meter.create_counter("spark.otel.local_e2e.python.rows", unit="1")

        with traced_spark(spark, "python.parent") as parent_span:
            context = parent_span.get_span_context()
            python_trace_id = f"{context.trace_id:032x}"
            python_parent_span_id = f"{context.span_id:016x}"

            spark.range(0, 64, 1, 4).createOrReplaceTempView("local_e2e_source")
            rows = spark.sql(
                f"""
                SELECT CAST(id % 4 AS INT) AS bucket, COUNT(*) AS cnt, '{run_id}' AS run_id
                FROM local_e2e_source
                GROUP BY CAST(id % 4 AS INT)
                ORDER BY bucket
                """
            ).collect()
            assert sum(row["cnt"] for row in rows) == 64

            logger.info(python_log_marker)
            row_counter.add(64, {"run.id": run_id})
            spark._jvm.org.apache.logging.log4j.LogManager.getLogger(
                "spark.otel.local.e2e.jvm.driver"
            ).error(jvm_driver_log_marker)

            inject_trace_context(spark)
            executor_count = spark._jvm.com.databrickslabs.otel.spark.testutil.JvmExecutorLogWorkload.run(
                spark._jsparkSession,
                jvm_executor_log_marker,
            )
            assert executor_count == 16
    finally:
        try:
            uninstrument(spark)
        finally:
            spark.stop()

    truth = _read_event_log(event_log_dir)
    return WorkloadResult(
        service_name=service_name,
        run_id=run_id,
        export_dir=_local_export_dir(),
        python_trace_id=python_trace_id,
        python_parent_span_id=python_parent_span_id,
        python_log_marker=python_log_marker,
        jvm_driver_log_marker=jvm_driver_log_marker,
        jvm_executor_log_marker=jvm_executor_log_marker,
        truth=truth,
    )


def _assert_event_log_truth(truth: EventLogTruth, service_name: str) -> None:
    assert truth.app_name == service_name
    assert truth.event_log_files
    assert any(path.stat().st_size > 0 for path in truth.event_log_files)
    assert truth.sql_execution_ids
    assert truth.job_ids
    assert truth.stage_keys
    assert truth.task_ids


def _assert_cross_runtime_traces(result: WorkloadResult, truth: EventLogTruth, signals: OtlpSignals) -> None:
    spans = signals.spans
    python_parent = _one_span(
        spans,
        lambda span: span.name == "python.parent" and span.span_id == result.python_parent_span_id,
        "python.parent span",
    )
    assert python_parent.trace_id == result.python_trace_id

    python_span_ids = {
        span.span_id
        for span in spans
        if span.trace_id == result.python_trace_id
        and span.name.startswith("spark.")
        and not span.name.startswith(("spark.job", "spark.stage", "spark.task"))
    }
    assert python_span_ids, [span.name for span in spans]
    valid_python_parent_ids = python_span_ids | {result.python_parent_span_id}

    sql_spans_by_execution_id = {
        span.long_attr("spark.sql.execution.id"): span
        for span in spans
        if span.name.startswith("sql.query") and span.long_attr("spark.sql.execution.id") is not None
    }
    job_spans_by_job_id = {
        int(span.long_attr("spark.job.id")): span
        for span in spans
        if span.name.startswith("spark.job") and span.long_attr("spark.job.id") is not None
    }
    stage_spans_by_key = {
        span.stage_key: span
        for span in spans
        if span.name.startswith("spark.stage") and span.stage_key is not None
    }
    task_spans_by_task_id = {
        span.long_attr("spark.task.id"): span
        for span in spans
        if span.name.startswith("spark.task") and span.long_attr("spark.task.id") is not None
    }

    assert set(sql_spans_by_execution_id) == truth.sql_execution_ids
    assert set(job_spans_by_job_id) == truth.job_ids
    assert set(stage_spans_by_key) == truth.stage_keys
    assert set(task_spans_by_task_id) == truth.task_ids

    for sql_span in sql_spans_by_execution_id.values():
        assert sql_span.trace_id == result.python_trace_id
        assert sql_span.parent_span_id in valid_python_parent_ids
        _assert_has_ancestor(spans, sql_span, result.python_parent_span_id)

    for job_id, sql_execution_id in truth.job_to_sql_execution_id.items():
        job_span = job_spans_by_job_id[job_id]
        sql_span = sql_spans_by_execution_id[sql_execution_id]
        assert job_span.parent_span_id == sql_span.span_id
        assert job_span.trace_id == sql_span.trace_id

    for job_id in truth.job_ids.difference(truth.job_to_sql_execution_id):
        job_span = job_spans_by_job_id[job_id]
        assert job_span.trace_id == result.python_trace_id
        assert job_span.parent_span_id in valid_python_parent_ids
        _assert_has_ancestor(spans, job_span, result.python_parent_span_id)

    for stage_key, job_id in truth.stage_to_job_id.items():
        stage_span = stage_spans_by_key[stage_key]
        job_span = job_spans_by_job_id[job_id]
        assert stage_span.parent_span_id == job_span.span_id
        assert stage_span.trace_id == job_span.trace_id


def _assert_metrics(result: WorkloadResult, truth: EventLogTruth, signals: OtlpSignals) -> None:
    metrics = signals.metrics
    assert metrics.sum_max_by("spark.job.count", "spark.job.id") == {job_id: 1 for job_id in truth.job_ids}
    assert {
        int(job_id): point.rounded_sum
        for job_id, point in metrics.histogram_max_by("spark.job.duration", "spark.job.id").items()
    } == truth.job_duration_ms
    assert metrics.sum_max_by("spark.stage.count", "spark.stage.id") == {
        stage_id: 1 for stage_id, _ in truth.stage_keys
    }
    assert metrics.sum_max_by("spark.stage.tasks.completed", "spark.stage.id") == {
        stage_id: count for (stage_id, _), count in truth.stage_task_counts.items()
    }
    assert {
        (int(stage_id), 0): point.rounded_sum
        for stage_id, point in metrics.histogram_max_by("spark.stage.duration", "spark.stage.id").items()
    } == truth.stage_duration_ms
    assert {
        key: point.count for key, point in metrics.histogram_max_by_stage("spark.task.duration").items()
    } == truth.stage_task_counts
    assert {
        key: point.rounded_sum for key, point in metrics.histogram_max_by_stage("spark.task.duration").items()
    } == truth.stage_task_duration_ms
    assert {
        key: point.count for key, point in metrics.histogram_max_by_stage("spark.task.jvm_gc_time").items()
    } == truth.stage_task_metric_counts
    assert {
        key: point.rounded_sum for key, point in metrics.histogram_max_by_stage("spark.task.jvm_gc_time").items()
    } == truth.stage_task_gc_ms
    assert metrics.sum_max_by("spark.otel.local_e2e.python.rows", "run.id") == {result.run_id: 64}


def _assert_logs(result: WorkloadResult, truth: EventLogTruth, signals: OtlpSignals) -> None:
    bodies = [log.body for log in signals.logs]
    assert result.python_log_marker in bodies
    assert result.jvm_driver_log_marker in bodies
    assert result.jvm_executor_log_marker in bodies

    task_log_ids = {
        log.long_attr("spark.task.id")
        for log in signals.logs
        if log.long_attr("spark.task.id") is not None
    }
    assert task_log_ids == truth.task_ids
    assert any(log.string_attr("event.name") == "application.start" for log in signals.logs)
    assert any(log.string_attr("event.name") == "application.end" for log in signals.logs)


def _read_ready_signals(result: WorkloadResult) -> OtlpSignals | None:
    signals = OtlpFileExport.read(result.export_dir, result.service_name)
    if not result.truth.sql_execution_ids.issubset(
        {span.long_attr("spark.sql.execution.id") for span in signals.spans}
    ):
        return None
    if not result.truth.task_ids.issubset({span.long_attr("spark.task.id") for span in signals.spans}):
        return None
    bodies = {log.body for log in signals.logs}
    if not {result.python_log_marker, result.jvm_driver_log_marker, result.jvm_executor_log_marker}.issubset(bodies):
        return None
    if not any(log.string_attr("event.name") == "application.end" for log in signals.logs):
        return None
    required_metrics = {
        "spark.job.count",
        "spark.job.duration",
        "spark.stage.duration",
        "spark.task.duration",
        "spark.task.jvm_gc_time",
        "spark.otel.local_e2e.python.rows",
    }
    if not all(signals.metrics.has_metric(metric_name) for metric_name in required_metrics):
        return None
    return signals


def _read_ready_victoria(result: WorkloadResult) -> VictoriaResult | None:
    service_selector = urllib.parse.quote(f'{{service_name="{result.service_name}"}}')
    metrics = _http_get(f"{_victoria_metrics_url()}/api/v1/series?match[]={service_selector}")
    logs = _http_post_form(
        f"{_victoria_logs_url()}/select/logsql/query",
        {
            "query": (
                f'"{result.python_log_marker}" '
                f'OR "{result.jvm_driver_log_marker}" '
                f'OR "{result.jvm_executor_log_marker}"'
            )
        },
    )
    trace_services = _http_get(f"{_victoria_traces_url()}/select/jaeger/api/services")
    trace_operations = _http_get(
        f"{_victoria_traces_url()}/select/jaeger/api/services/{urllib.parse.quote(result.service_name)}/operations"
    )
    ready = (
        "spark_job_duration" in metrics
        and "spark_otel_local_e2e_python_rows" in metrics
        and result.python_log_marker in logs
        and result.jvm_driver_log_marker in logs
        and result.jvm_executor_log_marker in logs
        and result.service_name in trace_services
        and "python.parent" in trace_operations
        and "sql.query" in trace_operations
    )
    return VictoriaResult(metrics, logs, trace_services, trace_operations) if ready else None


def _read_event_log(event_log_dir: Path) -> EventLogTruth:
    files = [path for path in event_log_dir.rglob("*") if path.is_file() and not path.name.startswith(".")]
    events: list[dict[str, Any]] = []
    for path in files:
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                clean = line.strip()
                if clean.startswith("{"):
                    events.append(json.loads(clean))

    app_starts = [event for event in events if event.get("Event") == "SparkListenerApplicationStart"]
    assert app_starts, f"Spark event log had no application start event in {event_log_dir}"
    app_start = app_starts[0]

    sql_starts = {
        _event_int(event, "executionId", "Execution ID")
        for event in events
        if str(event.get("Event", "")).endswith("SparkListenerSQLExecutionStart")
    }
    sql_ends = {
        _event_int(event, "executionId", "Execution ID")
        for event in events
        if str(event.get("Event", "")).endswith("SparkListenerSQLExecutionEnd")
    }
    job_starts = {
        _event_int(event, "Job ID"): event
        for event in events
        if event.get("Event") == "SparkListenerJobStart"
    }
    job_ends = {
        _event_int(event, "Job ID"): event
        for event in events
        if event.get("Event") == "SparkListenerJobEnd"
    }
    successful_job_ids = {
        job_id for job_id, event in job_ends.items() if "JobSucceeded" in json.dumps(event.get("Job Result", ""))
    }
    stage_completed = {
        _stage_key(event.get("Stage Info", {})): event
        for event in events
        if event.get("Event") == "SparkListenerStageCompleted"
    }
    completed_stage_keys = set(stage_completed)
    task_ends = [
        event
        for event in events
        if event.get("Event") == "SparkListenerTaskEnd"
        and (_event_int(event, "Stage ID"), _event_int(event, "Stage Attempt ID")) in completed_stage_keys
    ]
    stage_to_job_id = {
        _stage_key(stage_info): job_id
        for job_id, event in job_starts.items()
        for stage_info in event.get("Stage Infos", [])
        if job_id in successful_job_ids and _stage_key(stage_info) in completed_stage_keys
    }
    stage_task_counts = {
        key: _event_int(event.get("Stage Info", {}), "Number of Tasks")
        for key, event in stage_completed.items()
    }

    return EventLogTruth(
        app_name=str(app_start.get("App Name", "")),
        app_id=str(app_start.get("App ID", "")),
        event_log_files=files,
        sql_execution_ids={value for value in sql_starts.intersection(sql_ends) if value is not None},
        job_ids=successful_job_ids,
        job_to_sql_execution_id={
            job_id: sql_id
            for job_id, event in job_starts.items()
            if job_id in successful_job_ids
            for sql_id in [_job_sql_execution_id(event)]
            if sql_id is not None
        },
        stage_keys=completed_stage_keys,
        stage_to_job_id=stage_to_job_id,
        stage_task_counts=stage_task_counts,
        stage_duration_ms={
            key: _stage_duration_ms(event.get("Stage Info", {}))
            for key, event in stage_completed.items()
        },
        job_duration_ms={
            job_id: _event_int(job_ends[job_id], "Completion Time") - _event_int(job_starts[job_id], "Submission Time")
            for job_id in successful_job_ids
            if job_id in job_starts and _event_int(job_ends[job_id], "Completion Time") is not None
        },
        stage_task_duration_ms=_sum_by_stage(task_ends, _task_duration_ms),
        stage_task_metric_counts=_count_by_stage(
            [event for event in task_ends if event.get("Task Metrics") is not None]
        ),
        stage_task_gc_ms=_sum_by_stage(
            task_ends,
            lambda event: _event_int(event.get("Task Metrics", {}), "JVM GC Time") or 0,
        ),
        task_ids={
            task_id
            for event in task_ends
            for task_id in [_event_int(event.get("Task Info", {}), "Task ID")]
            if task_id is not None
        },
    )


def _event_int(event: dict[str, Any], *keys: str) -> int | None:
    for key in keys:
        if key in event and event[key] is not None:
            return int(event[key])
    return None


def _stage_key(stage_info: dict[str, Any]) -> tuple[int, int]:
    return (
        int(stage_info.get("Stage ID")),
        int(stage_info.get("Stage Attempt ID", stage_info.get("Stage Attempt Number", 0))),
    )


def _job_sql_execution_id(event: dict[str, Any]) -> int | None:
    properties = event.get("Properties", {}) or {}
    if isinstance(properties, dict):
        value = properties.get("spark.sql.execution.id")
        return int(value) if value is not None else None
    if isinstance(properties, list):
        for entry in properties:
            if isinstance(entry, dict) and entry.get("key") == "spark.sql.execution.id":
                return int(entry.get("value"))
    return None


def _stage_duration_ms(stage_info: dict[str, Any]) -> int:
    submission = _event_int(stage_info, "Submission Time")
    completion = _event_int(stage_info, "Completion Time")
    return 0 if submission is None or completion is None else completion - submission


def _task_duration_ms(event: dict[str, Any]) -> int:
    task_info = event.get("Task Info", {})
    return int(task_info.get("Finish Time")) - int(task_info.get("Launch Time"))


def _sum_by_stage(events: list[dict[str, Any]], value_fn) -> dict[tuple[int, int], int]:
    totals: dict[tuple[int, int], int] = defaultdict(int)
    for event in events:
        stage_id = _event_int(event, "Stage ID")
        attempt_id = _event_int(event, "Stage Attempt ID")
        if stage_id is not None and attempt_id is not None:
            totals[(stage_id, attempt_id)] += value_fn(event)
    return dict(totals)


def _count_by_stage(events: list[dict[str, Any]]) -> dict[tuple[int, int], int]:
    totals: dict[tuple[int, int], int] = defaultdict(int)
    for event in events:
        stage_id = _event_int(event, "Stage ID")
        attempt_id = _event_int(event, "Stage Attempt ID")
        if stage_id is not None and attempt_id is not None:
            totals[(stage_id, attempt_id)] += 1
    return dict(totals)


def _one_span(spans: list[OtlpSpan], predicate, label: str) -> OtlpSpan:
    matches = [span for span in spans if predicate(span)]
    assert len(matches) == 1, f"expected one {label}, got {[span.name for span in matches]}"
    return matches[0]


def _assert_has_ancestor(spans: list[OtlpSpan], span: OtlpSpan, ancestor_span_id: str) -> None:
    by_id = {item.span_id: item for item in spans}
    current = span
    seen = set()
    while current.parent_span_id and current.parent_span_id not in seen:
        if current.parent_span_id == ancestor_span_id:
            return
        seen.add(current.parent_span_id)
        current = by_id.get(current.parent_span_id)
        if current is None:
            break
    raise AssertionError(f"{span.name} did not descend from span {ancestor_span_id}")


def _eventually(fn, *, timeout_s: int):
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value is not None:
                return value
        except Exception as exc:  # pragma: no cover - retained for better timeout diagnostics
            last_error = exc
        time.sleep(1)
    if last_error is not None:
        raise last_error
    raise AssertionError(f"condition not met within {timeout_s}s")


def _http_get(url: str) -> str:
    with urllib.request.urlopen(url, timeout=3) as response:
        return response.read().decode("utf-8")


def _http_post_form(url: str, params: dict[str, str]) -> str:
    body = urllib.parse.urlencode(params).encode("utf-8")
    request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/x-www-form-urlencoded"})
    with urllib.request.urlopen(request, timeout=3) as response:
        return response.read().decode("utf-8")


def _local_export_dir() -> Path:
    default = Path(__file__).resolve().parents[2] / "docker" / "local-otel" / "data" / "otelcol"
    return Path(os.getenv("SPARK_OTEL_LOCAL_EXPORT_DIR", default))


def _victoria_metrics_url() -> str:
    return os.getenv("VICTORIA_METRICS_URL", "http://127.0.0.1:8428")


def _victoria_logs_url() -> str:
    return os.getenv("VICTORIA_LOGS_URL", "http://127.0.0.1:9428")


def _victoria_traces_url() -> str:
    return os.getenv("VICTORIA_TRACES_URL", "http://127.0.0.1:10428")


@dataclass(frozen=True)
class WorkloadResult:
    service_name: str
    run_id: str
    export_dir: Path
    python_trace_id: str
    python_parent_span_id: str
    python_log_marker: str
    jvm_driver_log_marker: str
    jvm_executor_log_marker: str
    truth: EventLogTruth


@dataclass(frozen=True)
class EventLogTruth:
    app_name: str
    app_id: str
    event_log_files: list[Path]
    sql_execution_ids: set[int]
    job_ids: set[int]
    job_to_sql_execution_id: dict[int, int]
    stage_keys: set[tuple[int, int]]
    stage_to_job_id: dict[tuple[int, int], int]
    stage_task_counts: dict[tuple[int, int], int]
    stage_duration_ms: dict[tuple[int, int], int]
    job_duration_ms: dict[int, int]
    stage_task_duration_ms: dict[tuple[int, int], int]
    stage_task_metric_counts: dict[tuple[int, int], int]
    stage_task_gc_ms: dict[tuple[int, int], int]
    task_ids: set[int]


@dataclass(frozen=True)
class VictoriaResult:
    metrics_response: str
    logs_response: str
    trace_services_response: str
    trace_operations_response: str


@dataclass(frozen=True)
class OtlpSignals:
    spans: list[OtlpSpan]
    metrics: OtlpMetrics
    logs: list[OtlpLog]


@dataclass(frozen=True)
class OtlpSpan:
    name: str
    trace_id: str
    span_id: str
    parent_span_id: str
    attrs: dict[str, str]
    scope_name: str

    def long_attr(self, key: str) -> int | None:
        value = self.attrs.get(key)
        return int(value) if value not in {None, ""} else None

    @property
    def stage_key(self) -> tuple[int, int] | None:
        stage_id = self.long_attr("spark.stage.id")
        attempt_id = self.long_attr("spark.stage.attempt.id")
        if stage_id is None or attempt_id is None:
            return None
        return (stage_id, attempt_id)


@dataclass(frozen=True)
class OtlpLog:
    body: str
    attrs: dict[str, str]

    def string_attr(self, key: str) -> str | None:
        return self.attrs.get(key)

    def long_attr(self, key: str) -> int | None:
        value = self.attrs.get(key)
        return int(value) if value not in {None, ""} else None


@dataclass(frozen=True)
class MetricPoint:
    name: str
    kind: str
    attrs: dict[str, str]
    count: int
    sum: float

    @property
    def rounded_sum(self) -> int:
        return round(self.sum)

    def attr(self, key: str) -> str | None:
        return self.attrs.get(key)

    def stage_key(self) -> tuple[int, int] | None:
        stage_id = self.attrs.get("spark.stage.id")
        attempt_id = self.attrs.get("spark.stage.attempt.id")
        if stage_id is None or attempt_id is None:
            return None
        return (int(stage_id), int(attempt_id))


@dataclass(frozen=True)
class OtlpMetrics:
    points: list[MetricPoint]

    def has_metric(self, name: str) -> bool:
        return any(point.name == name for point in self.points)

    def sum_max_by(self, metric_name: str, attr: str) -> dict[Any, int]:
        grouped: dict[Any, list[int]] = defaultdict(list)
        for point in self.points:
            value = point.attr(attr)
            if point.name == metric_name and point.kind == "sum" and value is not None:
                key: Any = int(value) if str(value).isdigit() else value
                grouped[key].append(point.rounded_sum)
        return {key: max(values) for key, values in grouped.items()}

    def histogram_max_by(self, metric_name: str, attr: str) -> dict[Any, MetricPoint]:
        grouped: dict[Any, list[MetricPoint]] = defaultdict(list)
        for point in self.points:
            value = point.attr(attr)
            if point.name == metric_name and point.kind == "histogram" and value is not None:
                grouped[int(value)].append(point)
        return {key: max(values, key=_histogram_order_key) for key, values in grouped.items()}

    def histogram_max_by_stage(self, metric_name: str) -> dict[tuple[int, int], MetricPoint]:
        grouped: dict[tuple[int, int], list[MetricPoint]] = defaultdict(list)
        for point in self.points:
            stage_key = point.stage_key()
            if point.name == metric_name and point.kind == "histogram" and stage_key is not None:
                grouped[stage_key].append(point)
        return {key: max(values, key=_histogram_order_key) for key, values in grouped.items()}


def _histogram_order_key(point: MetricPoint) -> tuple[float, int]:
    return (point.sum, point.count)


class OtlpFileExport:
    @staticmethod
    def read(export_dir: Path, service_name: str) -> OtlpSignals:
        nodes = []
        if export_dir.is_dir():
            for path in export_dir.iterdir():
                if path.is_file():
                    nodes.extend(_read_json_lines(path))
        return OtlpSignals(
            spans=[span for node in nodes for span in _read_spans(node, service_name)],
            metrics=OtlpMetrics([metric for node in nodes for metric in _read_metrics(node, service_name)]),
            logs=[log for node in nodes for log in _read_logs(node, service_name)],
        )


def _read_json_lines(path: Path) -> list[dict[str, Any]]:
    nodes = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            try:
                nodes.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return nodes


def _read_spans(root: dict[str, Any], service_name: str) -> list[OtlpSpan]:
    spans = []
    for resource in root.get("resourceSpans", []):
        if not _resource_matches(resource, service_name):
            continue
        for scope_spans in resource.get("scopeSpans", []):
            scope_name = str(scope_spans.get("scope", {}).get("name", ""))
            for span in scope_spans.get("spans", []):
                spans.append(
                    OtlpSpan(
                        name=str(span.get("name", "")),
                        trace_id=str(span.get("traceId", "")),
                        span_id=str(span.get("spanId", "")),
                        parent_span_id=str(span.get("parentSpanId", "")),
                        attrs=_attributes(span),
                        scope_name=scope_name,
                    )
                )
    return spans


def _read_metrics(root: dict[str, Any], service_name: str) -> list[MetricPoint]:
    metrics = []
    for resource in root.get("resourceMetrics", []):
        if not _resource_matches(resource, service_name):
            continue
        for scope_metrics in resource.get("scopeMetrics", []):
            for metric in scope_metrics.get("metrics", []):
                name = str(metric.get("name", ""))
                for point in metric.get("sum", {}).get("dataPoints", []):
                    metrics.append(MetricPoint(name, "sum", _attributes(point), count=1, sum=_numeric_value(point)))
                for point in metric.get("histogram", {}).get("dataPoints", []):
                    metrics.append(
                        MetricPoint(
                            name,
                            "histogram",
                            _attributes(point),
                            count=int(point.get("count", 0)),
                            sum=float(point.get("sum", 0.0)),
                        )
                    )
    return metrics


def _read_logs(root: dict[str, Any], service_name: str) -> list[OtlpLog]:
    logs = []
    for resource in root.get("resourceLogs", []):
        if not _resource_matches(resource, service_name):
            continue
        for scope_logs in resource.get("scopeLogs", []):
            for log in scope_logs.get("logRecords", []):
                logs.append(OtlpLog(body=_value_text(log.get("body", {})), attrs=_attributes(log)))
    return logs


def _resource_matches(resource_node: dict[str, Any], service_name: str) -> bool:
    return _attributes(resource_node.get("resource", {})).get("service.name") == service_name


def _attributes(node: dict[str, Any]) -> dict[str, str]:
    return {str(attr.get("key", "")): _value_text(attr.get("value", {})) for attr in node.get("attributes", [])}


def _value_text(value: dict[str, Any]) -> str:
    for field in ("stringValue", "intValue", "doubleValue", "boolValue"):
        if field in value:
            return str(value[field])
    return ""


def _numeric_value(point: dict[str, Any]) -> float:
    if "asInt" in point:
        return float(point["asInt"])
    if "asDouble" in point:
        return float(point["asDouble"])
    return 0.0
