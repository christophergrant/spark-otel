"""Tests for schema URL, log correlation, taxonomy, and plan fingerprints."""

from __future__ import annotations

import logging

import pytest
from opentelemetry import trace

import pyspark_otel._resource_build as resource_build_mod
import pyspark_otel.auto as auto_mod
from pyspark_otel._resource_build import build_resource
from pyspark_otel.error_taxonomy import classify_exception
from pyspark_otel.log_correlation import LogCorrelationFilter
from pyspark_otel.plan_fingerprint import (
    PlanFingerprintPolicy,
    plan_fingerprint_attributes_from_dataframe,
)
from pyspark_otel.telemetry_schema import TELEMETRY_SCHEMA_URL


class _AnalyzedPlan:
    def __init__(self, text: str):
        self._text = text

    def treeString(self) -> str:
        return self._text


class _QueryExecution:
    def __init__(self, text: str):
        self._text = text

    def analyzed(self):
        return _AnalyzedPlan(self._text)


class _Jdf:
    def __init__(self, text: str):
        self._text = text
        self.query_execution_calls = 0

    def queryExecution(self):
        self.query_execution_calls += 1
        return _QueryExecution(self._text)


class _DataFrame:
    def __init__(self, text: str):
        self._jdf = _Jdf(text)


def teardown_function():
    auto_mod.uninstrument()
    resource_build_mod._clear_resource_cache_for_tests()


def test_build_resource_applies_pyspark_otel_schema_url():
    resource = build_resource(None, "spark-test")

    assert resource.attributes["service.name"] == "spark-test"
    assert getattr(resource, "schema_url", "") == TELEMETRY_SCHEMA_URL


def test_build_resource_infers_surface_from_extra_attrs():
    resource = build_resource(None, "sdp-test", extra_attrs={"sdp.pipeline.id": "pipeline-123"})

    assert resource.attributes["databricks.surface"] == "sdp"


def test_build_resource_preserves_explicit_surface_override():
    resource = build_resource(None, "custom-test", extra_attrs={"databricks.surface": "custom"})

    assert resource.attributes["databricks.surface"] == "custom"


def test_build_resource_reuses_detection_per_spark_session(monkeypatch):
    calls = []

    class _Detector:
        def __init__(self, spark_session):
            self._spark_session = spark_session

        def detect_attributes(self):
            calls.append(self._spark_session)
            return {"databricks.workspace.id": "123"}

    spark = object()
    monkeypatch.setattr("pyspark_otel.resource.DatabricksResourceDetector", _Detector)

    first = build_resource(spark, "svc-a")
    second = build_resource(spark, "svc-b", extra_attrs={"databricks.surface": "custom"})

    assert calls == [spark]
    assert first.attributes["service.name"] == "svc-a"
    assert second.attributes["service.name"] == "svc-b"
    assert second.attributes["databricks.surface"] == "custom"


def test_log_correlation_filter_adds_current_trace_and_databricks_resource_attrs(otel_env):
    record = logging.makeLogRecord({"name": "my.app", "msg": "hello"})
    filter_ = LogCorrelationFilter(
        resource_attrs={
            "databricks.job.id": "job-123",
            "spark.application.id": "app-456",
            "authorization": "secret",
        }
    )

    with trace.get_tracer("test").start_as_current_span("parent") as span:
        filter_.filter(record)
        context = span.get_span_context()

    assert getattr(record, "otel.trace_id") == format(context.trace_id, "032x")
    assert getattr(record, "otel.span_id") == format(context.span_id, "016x")
    assert getattr(record, "otel.trace_sampled") is True
    assert getattr(record, "databricks.job.id") == "job-123"
    assert getattr(record, "spark.application.id") == "app-456"
    assert not hasattr(record, "authorization")


def test_error_taxonomy_classifies_spark_analysis_error():
    class AnalysisException(Exception):
        def getErrorClass(self):
            return "TABLE_OR_VIEW_NOT_FOUND"

        def getSqlState(self):
            return "42P01"

    attrs = classify_exception(AnalysisException("Table missing"))

    assert attrs["error.category"] == "spark_analysis"
    assert attrs["error.phase"] == "planning"
    assert attrs["error.owner"] == "user"
    assert attrs["error.retryable"] is False
    assert attrs["error.code"] == "TABLE_OR_VIEW_NOT_FOUND"
    assert attrs["error.sql_state"] == "42P01"


def test_plan_fingerprint_is_off_by_default_and_does_not_ask_spark_for_plan():
    df = _DataFrame("Filter (customer_id#12L = 123)\n+- Relation orders#99")

    assert plan_fingerprint_attributes_from_dataframe(df) == {}
    assert df._jdf.query_execution_calls == 0


def test_plan_fingerprint_groups_literal_insensitive_analyzed_plans():
    policy = PlanFingerprintPolicy(capture=True)
    left = plan_fingerprint_attributes_from_dataframe(
        _DataFrame("Filter (customer_id#12L = 123)\n+- Relation orders#99"),
        policy=policy,
    )
    right = plan_fingerprint_attributes_from_dataframe(
        _DataFrame("Filter (customer_id#98L = 456)\n+- Relation orders#88"),
        policy=policy,
    )

    assert left["spark.plan.fingerprint"] == right["spark.plan.fingerprint"]
    assert left["spark.plan.fingerprint.mode"] == "analyzed_literal_insensitive"
    assert left["spark.plan.node_count"] == 2
    assert left["spark.plan.truncated"] is False
    assert "spark.plan.literal_fingerprint" not in left


def test_plan_literal_fingerprint_requires_key_and_distinguishes_literals():
    policy = PlanFingerprintPolicy(
        capture=True,
        capture_literal_fingerprint=True,
        literal_fingerprint_key="secret-hmac-key",
    )
    left = plan_fingerprint_attributes_from_dataframe(
        _DataFrame("Filter (customer_id#12L = 123)\n+- Relation orders#99"),
        policy=policy,
    )
    right = plan_fingerprint_attributes_from_dataframe(
        _DataFrame("Filter (customer_id#98L = 456)\n+- Relation orders#88"),
        policy=policy,
    )

    assert left["spark.plan.fingerprint"] == right["spark.plan.fingerprint"]
    assert left["spark.plan.literal_fingerprint"] != right["spark.plan.literal_fingerprint"]
    assert left["spark.plan.literal_fingerprint.mode"] == "analyzed_literal_sensitive_hmac"


def test_plan_fingerprint_uses_canonical_text_for_counts_and_literal_hmac():
    policy = PlanFingerprintPolicy(
        capture=True,
        capture_literal_fingerprint=True,
        literal_fingerprint_key="secret-hmac-key",
    )
    left = plan_fingerprint_attributes_from_dataframe(
        _DataFrame("Filter   (customer_id#12L = 123)\n\n+- Relation orders#99"),
        policy=policy,
    )
    right = plan_fingerprint_attributes_from_dataframe(
        _DataFrame("Filter (customer_id#12L = 123)\n+- Relation orders#99\n\n"),
        policy=policy,
    )

    assert left["spark.plan.fingerprint"] == right["spark.plan.fingerprint"]
    assert left["spark.plan.literal_fingerprint"] == right["spark.plan.literal_fingerprint"]
    assert left["spark.plan.node_count"] == 2
    assert right["spark.plan.node_count"] == 2


def test_auto_sql_span_adds_opt_in_plan_fingerprint(monkeypatch, otel_env):
    class SparkSession:
        def __init__(self):
            self._tags = set()

        def sql(self, _query, *args, **kwargs):
            return _DataFrame("Project [name#12]\n+- Filter (customer_id#99L = 123)")

        def addTag(self, tag):
            self._tags.add(tag)

        def removeTag(self, tag):
            self._tags.discard(tag)

        def getTags(self):
            return list(self._tags)

    monkeypatch.setenv("PYSPARK_OTEL_TELEMETRY_CAPTURE_PLAN_FINGERPRINT", "true")
    monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda *_args, **_kwargs: None)
    auto_mod._state.tracer = trace.get_tracer("pyspark.otel.auto")

    spark = SparkSession()
    auto_mod.instrument(spark, create_spans=True)
    spark.sql("SELECT name FROM customers WHERE customer_id = 123")

    span = next(span for span in otel_env.get_finished_spans() if span.name == "spark.sql")
    assert "db.query.text" in span.attributes
    assert span.attributes["spark.plan.fingerprint.mode"] == "analyzed_literal_insensitive"
    assert "spark.plan.text" not in span.attributes


def test_auto_span_adds_error_taxonomy_on_exception(monkeypatch, otel_env):
    class SparkSession:
        def __init__(self):
            self._tags = set()

        def sql(self, _query, *args, **kwargs):
            class AnalysisException(Exception):
                def getErrorClass(self):
                    return "UNRESOLVED_COLUMN"

            raise AnalysisException("cannot resolve column customer_secret")

        def addTag(self, tag):
            self._tags.add(tag)

        def removeTag(self, tag):
            self._tags.discard(tag)

        def getTags(self):
            return list(self._tags)

    monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda *_args, **_kwargs: None)
    auto_mod._state.tracer = trace.get_tracer("pyspark.otel.auto")

    spark = SparkSession()
    auto_mod.instrument(spark, create_spans=True)

    with pytest.raises(Exception, match="cannot resolve"):
        spark.sql("SELECT missing")

    span = next(span for span in otel_env.get_finished_spans() if span.name == "spark.sql")
    assert span.attributes["error.category"] == "spark_analysis"
    assert span.attributes["error.phase"] == "planning"
    assert span.attributes["error.code"] == "UNRESOLVED_COLUMN"
