"""Tests for worker-side UDF tracing wrappers and span attributes."""

import sys
import types

import pytest
from opentelemetry import trace
from opentelemetry.trace import StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

import pyspark_otel._udf_attributes as udf_attrs_mod
import pyspark_otel._udf_context as udf_context_mod
import pyspark_otel._udf_sampling as udf_sampling_mod
import pyspark_otel.udf as udf_mod
from pyspark_otel.udf import (
    trace_headers,
    traced_apply_in_arrow,
    traced_map_in_pandas,
    traced_pandas_udf,
    traced_udf,
)


class FakeTaskContext:
    def __init__(
        self,
        local_props=None,
        partition_id=3,
        attempt_number=1,
        task_attempt_id=12345,
        stage_id=9,
    ):
        self._local_props = dict(local_props or {})
        self._partition_id = partition_id
        self._attempt_number = attempt_number
        self._task_attempt_id = task_attempt_id
        self._stage_id = stage_id

    def getLocalProperty(self, key):
        return self._local_props.get(key)

    def partitionId(self):
        return self._partition_id

    def attemptNumber(self):
        return self._attempt_number

    def taskAttemptId(self):
        return self._task_attempt_id

    def stageId(self):
        return self._stage_id


def _install_fake_pyspark(monkeypatch, tc):
    fake_pyspark = types.ModuleType("pyspark")

    class TaskContextProxy:
        @staticmethod
        def get():
            return tc

    fake_pyspark.TaskContext = TaskContextProxy

    fake_sql_functions = types.ModuleType("pyspark.sql.functions")

    def fake_udf(fn, returnType=None):
        fn._return_type = returnType
        return fn

    def fake_pandas_udf(fn=None, returnType=None, functionType=None):
        if fn is None:
            def decorator(inner):
                inner._return_type = returnType
                inner._function_type = functionType
                return inner

            return decorator

        fn._return_type = returnType
        fn._function_type = functionType
        return fn

    fake_sql_functions.udf = fake_udf
    fake_sql_functions.pandas_udf = fake_pandas_udf

    fake_sql = types.ModuleType("pyspark.sql")
    fake_sql.functions = fake_sql_functions

    monkeypatch.setitem(sys.modules, "pyspark", fake_pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", fake_sql)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", fake_sql_functions)


def _seed_parent_trace():
    tracer = trace.get_tracer("test.udf.parent")
    carrier = {}
    with tracer.start_as_current_span("parent.seed") as span:
        TraceContextTextMapPropagator().inject(carrier)
        parent_ctx = span.get_span_context()
    return carrier["traceparent"], parent_ctx


@pytest.fixture(autouse=True)
def _reset_udf_globals():
    udf_sampling_mod._TASK_SPAN_COUNTS.clear()
    udf_sampling_mod._TASK_WARNED.clear()


def test_trace_headers_includes_tracestate(monkeypatch):
    tc = FakeTaskContext(
        local_props={
            "traceparent": None,
            "spark.job.tags": (
                "SparkConnect_Tag_traceparent:00-0123456789abcdef0123456789abcdef-0123456789abcdef-01,"
                "SparkConnect_Tag_tracestate:vendor=1"
            ),
        }
    )
    _install_fake_pyspark(monkeypatch, tc)

    headers = trace_headers()

    assert headers["traceparent"].startswith("00-0123456789abcdef")
    assert headers["tracestate"] == "vendor=1"


def test_trace_headers_includes_baggage(monkeypatch):
    tc = FakeTaskContext(
        local_props={
            "traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
            "baggage": "tenant=acme",
        }
    )
    _install_fake_pyspark(monkeypatch, tc)

    headers = trace_headers()

    assert headers["baggage"] == "tenant=acme"


def test_traced_udf_sets_parent_and_attributes(otel_env, monkeypatch):
    traceparent, parent_ctx = _seed_parent_trace()
    tc = FakeTaskContext(
        local_props={
            "traceparent": traceparent,
            "spark.databricks.clusterUsageTags.jobId": "185210384266982",
            "spark.databricks.clusterUsageTags.jobRunId": "356578725520426",
            "spark.databricks.clusterUsageTags.taskRunId": "1046101265009123",
            "spark.databricks.clusterUsageTags.taskKey": "serverless_baseline",
        },
        partition_id=7,
        attempt_number=2,
        task_attempt_id=998877,
        stage_id=44,
    )
    _install_fake_pyspark(monkeypatch, tc)

    @traced_udf("string", span_name="udf.scalar.test", sample_rate=1.0)
    def plus_one(value):
        return value + 1

    assert plus_one(1) == 2

    spans = [s for s in otel_env.get_finished_spans() if s.name == "udf.scalar.test"]
    assert len(spans) == 1
    span = spans[0]

    assert span.parent is not None
    assert span.parent.span_id == parent_ctx.span_id
    assert span.attributes["spark.udf.name"] == "plus_one"
    assert span.attributes["spark.udf.type"] == "scalar"
    assert span.attributes["spark.task.partition.id"] == 7
    assert span.attributes["spark.task.attempt"] == 2
    assert span.attributes["spark.task.attempt.id"] == 998877
    assert span.attributes["spark.stage.id"] == 44
    assert span.attributes["databricks.job.id"] == "185210384266982"
    assert span.attributes["databricks.job.run.id"] == "356578725520426"
    assert span.attributes["databricks.job.run.task.id"] == "1046101265009123"
    assert span.attributes["databricks.job.task.key"] == "serverless_baseline"


def test_traced_pandas_udf_records_batch_size(otel_env, monkeypatch):
    traceparent, _ = _seed_parent_trace()
    tc = FakeTaskContext(local_props={"traceparent": traceparent})
    _install_fake_pyspark(monkeypatch, tc)

    @traced_pandas_udf("long", span_name="udf.pandas.test")
    def identity(values):
        return values

    assert identity([1, 2, 3, 4]) == [1, 2, 3, 4]

    spans = [s for s in otel_env.get_finished_spans() if s.name == "udf.pandas.test"]
    assert len(spans) == 1
    span = spans[0]
    assert span.attributes["spark.udf.type"] == "pandas"
    assert span.attributes["spark.udf.batch.size"] == 4


def test_traced_map_in_pandas_records_batch_metrics(otel_env, monkeypatch):
    traceparent, _ = _seed_parent_trace()
    tc = FakeTaskContext(local_props={"traceparent": traceparent})
    _install_fake_pyspark(monkeypatch, tc)

    def passthrough(iterator):
        yield from iterator

    wrapped = traced_map_in_pandas(passthrough, span_name="udf.map.test")
    output = list(wrapped(iter([[1, 2, 3], [4, 5]])))

    assert output == [[1, 2, 3], [4, 5]]

    spans = [s for s in otel_env.get_finished_spans() if s.name == "udf.map.test"]
    assert len(spans) == 1
    span = spans[0]
    assert span.attributes["spark.udf.type"] == "mapInPandas"
    assert span.attributes["spark.udf.batch.count"] == 2
    assert span.attributes["spark.udf.batch.size"] == 5


def test_traced_apply_in_arrow_marks_errors(otel_env, monkeypatch):
    traceparent, _ = _seed_parent_trace()
    tc = FakeTaskContext(local_props={"traceparent": traceparent})
    _install_fake_pyspark(monkeypatch, tc)

    class Batch:
        num_rows = 10

    def boom(batch):
        raise ValueError("bad batch")

    wrapped = traced_apply_in_arrow(boom, span_name="udf.arrow.test")
    with pytest.raises(ValueError, match="bad batch"):
        wrapped(Batch())

    spans = [s for s in otel_env.get_finished_spans() if s.name == "udf.arrow.test"]
    assert len(spans) == 1
    span = spans[0]
    assert span.attributes["spark.udf.type"] == "applyInArrow"
    assert span.attributes["spark.udf.batch.size"] == 10
    assert span.status.status_code == StatusCode.ERROR


def test_traced_apply_in_arrow_supports_key_data_signature(otel_env, monkeypatch):
    traceparent, _ = _seed_parent_trace()
    tc = FakeTaskContext(local_props={"traceparent": traceparent})
    _install_fake_pyspark(monkeypatch, tc)

    class Batch:
        num_rows = 3

    def fn_with_key(key, data):
        return data

    wrapped = traced_apply_in_arrow(fn_with_key, span_name="udf.arrow.key_data")
    batch = Batch()
    assert wrapped((1,), batch) is batch

    spans = [s for s in otel_env.get_finished_spans() if s.name == "udf.arrow.key_data"]
    assert len(spans) == 1
    span = spans[0]
    assert span.attributes["spark.udf.type"] == "applyInArrow"
    assert span.attributes["spark.udf.batch.size"] == 3


def test_udf_span_cap_enforced_per_task(otel_env, monkeypatch):
    tc = FakeTaskContext(local_props={"traceparent": None})
    _install_fake_pyspark(monkeypatch, tc)

    @traced_udf(
        "string",
        span_name="udf.scalar.cap",
        sample_rate=1.0,
        max_spans_per_task=1,
        root_on_missing_parent=True,
    )
    def echo(value):
        return value

    assert echo("a") == "a"
    assert echo("b") == "b"

    spans = [s for s in otel_env.get_finished_spans() if s.name == "udf.scalar.cap"]
    assert len(spans) == 1


def test_databricks_attrs_fallback_to_env(otel_env, monkeypatch):
    tc = FakeTaskContext(local_props={})
    _install_fake_pyspark(monkeypatch, tc)
    monkeypatch.setenv("DATABRICKS_JOB_ID", "job-from-env")
    monkeypatch.setenv("DATABRICKS_JOB_RUN_ID", "run-from-env")
    monkeypatch.setenv("DATABRICKS_JOB_RUN_TASK_ID", "task-run-from-env")
    monkeypatch.setenv("DATABRICKS_TASK_KEY", "task-key-from-env")

    @traced_udf(
        "string",
        span_name="udf.scalar.env",
        sample_rate=1.0,
        root_on_missing_parent=True,
    )
    def identity(value):
        return value

    assert identity("x") == "x"
    spans = [s for s in otel_env.get_finished_spans() if s.name == "udf.scalar.env"]
    assert len(spans) == 1
    span = spans[0]
    assert span.attributes["databricks.job.id"] == "job-from-env"
    assert span.attributes["databricks.job.run.id"] == "run-from-env"
    assert span.attributes["databricks.job.run.task.id"] == "task-run-from-env"
    assert span.attributes["databricks.job.task.key"] == "task-key-from-env"


def test_databricks_job_run_id_falls_back_to_cluster_name(otel_env, monkeypatch):
    tc = FakeTaskContext(
        local_props={
            "spark.databricks.clusterUsageTags.jobId": "388103967174108",
            "spark.databricks.clusterUsageTags.clusterName": "job-388103967174108-run-468584155497532",
        }
    )
    _install_fake_pyspark(monkeypatch, tc)

    @traced_udf(
        "string",
        span_name="udf.scalar.cluster_name_run_id",
        sample_rate=1.0,
        root_on_missing_parent=True,
    )
    def identity(value):
        return value

    assert identity("x") == "x"
    spans = [s for s in otel_env.get_finished_spans() if s.name == "udf.scalar.cluster_name_run_id"]
    assert len(spans) == 1
    span = spans[0]
    assert span.attributes["databricks.job.id"] == "388103967174108"
    assert span.attributes["databricks.job.run.id"] == "468584155497532"
    assert "databricks.job.run.task.id" not in span.attributes


def test_task_context_and_local_property_helpers_handle_missing_pyspark(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyspark", types.ModuleType("pyspark"))

    class BrokenTaskContext:
        def getLocalProperty(self, _key):
            raise RuntimeError("missing")

    assert udf_mod._task_context() is None
    assert udf_context_mod._get_local_property(None, "traceparent") is None
    assert udf_context_mod._get_local_property(BrokenTaskContext(), "traceparent") is None


def test_trace_carrier_reads_direct_and_tagged_values():
    tc = FakeTaskContext(
        local_props={
            "spark.job.tags": "traceparent:tp,tracestate:ts,baggage:bg",
        }
    )

    assert udf_mod._trace_carrier(tc) == {
        "traceparent": "tp",
        "tracestate": "ts",
        "baggage": "bg",
    }

    direct = FakeTaskContext(local_props={"tracestate": "direct-ts", "baggage": "direct-bg"})
    assert udf_context_mod._tracestate_from_task_context(direct) == "direct-ts"
    assert udf_context_mod._baggage_from_task_context(direct) == "direct-bg"


def test_parse_and_resolution_helpers_clamp_and_default(monkeypatch):
    tc = FakeTaskContext(
        local_props={
            "spark.otel.udf.trace.enabled": "off",
            "spark.otel.udf.trace.sample.rate": "2",
            "spark.otel.udf.trace.max.spans.per.task": "0",
            "spark.otel.udf.trace.root.on.missing_parent": "yes",
            "spark.otel.udf.trace.record.batch.size": "no",
        }
    )

    assert udf_context_mod._safe_int("bad") is None
    assert udf_context_mod._parse_bool("maybe", True) is True
    assert udf_context_mod._parse_float("-1", 0.5) == 0.0
    assert udf_context_mod._parse_float("bad", 0.5) == 0.5
    assert udf_context_mod._parse_int("0", 5) == 0
    assert udf_context_mod._parse_int("bad", 5) == 5
    assert udf_context_mod._first_non_empty(None, "", "x") == "x"
    assert udf_context_mod._destination_traces_table("catalog.schema") == "catalog.schema.otel_spans"
    assert udf_context_mod._destination_traces_table("bad") == ""
    assert udf_sampling_mod._resolve_trace_enabled(tc) is False
    assert udf_sampling_mod._resolve_sample_rate(tc, None, "scalar") == 1.0
    assert udf_sampling_mod._resolve_sample_rate(tc, -1.0, "scalar") == 0.0
    assert udf_sampling_mod._resolve_sample_rate(tc, 2.0, "scalar") == 1.0
    assert udf_sampling_mod._resolve_max_spans_per_task(tc, None) == 0
    assert udf_sampling_mod._resolve_root_on_missing_parent(tc, None) is True
    assert udf_sampling_mod._resolve_record_batch_size(tc) is False

    monkeypatch.setenv("PYSPARK_OTEL_UDF_TRACE_SAMPLE_RATE", "0.25")
    assert udf_sampling_mod._resolve_sample_rate(FakeTaskContext(), None, "scalar") == 0.25


def test_worker_trace_export_settings_uses_runtime_workspace_fallback(monkeypatch):
    monkeypatch.setattr("pyspark_otel._export_auth.detect_runtime_workspace_host", lambda: "workspace.example.com")
    monkeypatch.setenv("PYSPARK_OTEL_AUTH_MODE", "native")

    settings = udf_mod._worker_trace_export_settings(
        FakeTaskContext(
            local_props={
                "spark.otel.databricks.destination": "main.otel",
                "spark.otel.service.name": "worker",
                "spark.otel.exporter.otlp.protocol": "http/protobuf",
                }
            )
        )

    assert settings[0] == "https://workspace.example.com/api/2.0/otel"
    assert settings[1] == "main.otel.otel_spans"
    assert settings[2] == "worker"
    assert settings[4] == "native"


def test_ensure_worker_trace_export_configures_once_and_tracks_unavailable(monkeypatch):
    calls = []
    providers = [None, None, object()]

    monkeypatch.setattr("pyspark_otel.trace_export._current_tracer_provider", lambda: providers[0])
    monkeypatch.setattr(
        udf_mod,
        "_worker_trace_export_settings",
        lambda _tc: (
            "https://collector.example.com/otel",
            "main.otel.otel_spans",
            "worker",
            "http/protobuf",
            "",
            "token",
            "",
            "",
            "",
            "",
        ),
    )
    monkeypatch.setattr(
        "pyspark_otel.trace_export.configure_trace_export",
        lambda *args, **kwargs: calls.append(kwargs),
    )

    udf_mod._WORKER_EXPORT_CONFIG_KEY = None
    udf_mod._WORKER_EXPORT_UNAVAILABLE_KEY = None
    udf_mod._ensure_worker_trace_export(FakeTaskContext())
    udf_mod._ensure_worker_trace_export(FakeTaskContext())

    assert len(calls) == 1
    assert calls[0]["config"].auth.mode == "bearer"

    providers[0] = providers[2]
    udf_mod._ensure_worker_trace_export(FakeTaskContext())
    assert len(calls) == 1


def test_ensure_worker_trace_export_marks_missing_endpoint_unavailable(monkeypatch):
    monkeypatch.setattr("pyspark_otel.trace_export._current_tracer_provider", lambda: None)
    monkeypatch.setattr(udf_mod, "_worker_trace_export_settings", lambda _tc: ("", "", "", "", "", "", "", "", "", ""))

    udf_mod._WORKER_EXPORT_CONFIG_KEY = None
    udf_mod._WORKER_EXPORT_UNAVAILABLE_KEY = None
    udf_mod._ensure_worker_trace_export(FakeTaskContext())

    assert udf_mod._WORKER_EXPORT_UNAVAILABLE_KEY == ("", "", "", "", "", "", "", "", "", "")


def test_task_key_reserve_sampling_and_batch_helpers(monkeypatch):
    udf_sampling_mod._TASK_SPAN_COUNTS.clear()
    udf_sampling_mod._TASK_WARNED.clear()
    tc = FakeTaskContext(task_attempt_id=None, stage_id=1, partition_id=2, attempt_number=3)

    assert udf_sampling_mod._task_key_for_limit(FakeTaskContext(task_attempt_id=42)) == "task_attempt:42"
    assert udf_sampling_mod._task_key_for_limit(tc) == "stage:1:partition:2:attempt:3"
    assert udf_sampling_mod._reserve_span_slot("disabled", 0) is False
    assert udf_sampling_mod._reserve_span_slot("task", 1) is True
    assert udf_sampling_mod._reserve_span_slot("task", 1) is False
    assert udf_sampling_mod._should_sample(1.0) is True
    assert udf_sampling_mod._should_sample(0.0) is False
    monkeypatch.setattr(udf_sampling_mod._RNG, "random", lambda: 0.2)
    assert udf_sampling_mod._should_sample(0.5) is True

    class Rows:
        num_rows = "4"

    class BrokenRows:
        @property
        def num_rows(self):
            raise RuntimeError("bad")

    assert udf_sampling_mod._safe_len(Rows()) == 4
    assert udf_sampling_mod._safe_len(BrokenRows()) is None
    assert udf_sampling_mod._safe_len("abcd") is None
    assert udf_sampling_mod._safe_len([1, 2, 3]) == 3
    assert udf_sampling_mod._infer_batch_size(("abc", {"a": 1}, [1, 2])) == 2


def test_task_and_databricks_attribute_collection_handles_errors_and_env(monkeypatch):
    class BrokenTaskContext:
        def getLocalProperty(self, _key):
            return None

        def partitionId(self):
            raise RuntimeError("bad")

        def attemptNumber(self):
            return "2"

    monkeypatch.setenv("DATABRICKS_WORKSPACE_ID", "123")
    monkeypatch.setenv("DATABRICKS_JOB_ID", "job-1")
    monkeypatch.setenv("DATABRICKS_CLUSTER_NAME", "job-job-1-run-run-1")

    attrs = udf_attrs_mod._collect_task_attributes(BrokenTaskContext())
    db_attrs = udf_attrs_mod._collect_databricks_attributes(BrokenTaskContext())

    assert attrs == {"spark.task.attempt": 2}
    assert db_attrs["databricks.workspace.id"] == "123"
    assert db_attrs["databricks.job.id"] == "job-1"
    assert "databricks.job.run.id" not in db_attrs


def test_record_span_error_never_raises():
    class BrokenSpan:
        def record_exception(self, _exc):
            raise RuntimeError("span closed")

    udf_attrs_mod._record_span_error(BrokenSpan(), ValueError("bad"))
