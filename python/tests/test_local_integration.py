"""
Local integration tests: boots a real local PySpark SparkSession, then verifies
the Python instrumentation works end-to-end (tag injection, span creation,
context manager, uninstrument).

This module does not assert JVM listener export. Live Classic listener/table
coverage lives in tests/databricks and requires OTEL_TEST_CLUSTER_ID plus table
environment variables.
"""

import pytest

# Skip entire module if pyspark is not available
pyspark = pytest.importorskip("pyspark")

from opentelemetry import trace  # noqa: E402
from opentelemetry.sdk.trace import TracerProvider  # noqa: E402
from opentelemetry.sdk.trace.export import SimpleSpanProcessor  # noqa: E402

from pyspark_otel.config import OtelConfig  # noqa: E402
from tests.conftest import InMemorySpanExporter  # noqa: E402

pytestmark = pytest.mark.integration

_PYTHON_SPAN_ONLY_CONFIG = OtelConfig()


@pytest.fixture(scope="module")
def spark_local():
    """Boot a real local SparkSession for Python instrumentation tests."""
    from pyspark.sql import SparkSession

    try:
        spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("python-local-integration")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except RuntimeError as exc:
        if "Only remote Spark sessions using Databricks Connect are supported" in str(exc):
            pytest.skip("local classic PySpark is unavailable; installed pyspark only supports Databricks Connect")
        raise
    yield spark
    spark.stop()


@pytest.fixture(autouse=True)
def otel_env_local():
    """Fresh TracerProvider + InMemorySpanExporter per test."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    # Reset global tracer provider (centralized in conftest._reset_otel_globals)
    from tests.conftest import _reset_otel_globals
    _reset_otel_globals()
    trace.set_tracer_provider(provider)
    yield exporter
    provider.shutdown()
    exporter.clear()


def test_instrument_with_create_spans(spark_local, otel_env_local):
    """instrument() with create_spans=True creates Python spans for spark.sql()."""
    from pyspark_otel.auto import instrument, uninstrument

    instrument(spark_local, create_spans=True, config=_PYTHON_SPAN_ONLY_CONFIG)
    try:
        spark_local.sql("SELECT 1 AS x").collect()

        spans = otel_env_local.get_finished_spans()
        span_names = [s.name for s in spans]
        # Should have at least a spark.sql span and a spark.collect span
        assert any("spark.sql" in name for name in span_names), f"Expected spark.sql span, got: {span_names}"
        assert any("spark.collect" in name for name in span_names), f"Expected spark.collect span, got: {span_names}"
    finally:
        uninstrument(spark_local)


def test_traced_spark_context_manager(spark_local, otel_env_local):
    """traced_spark() context manager creates a parent span."""
    from pyspark_otel.context import traced_spark

    with traced_spark(spark_local, "etl.step"):
        spark_local.sql("SELECT 42").collect()

    spans = otel_env_local.get_finished_spans()
    parent_spans = [s for s in spans if s.name == "etl.step"]
    assert len(parent_spans) == 1, f"Expected one etl.step span, got: {[s.name for s in spans]}"


def test_dataframe_actions_instrumented(spark_local, otel_env_local):
    """DataFrame .collect() and .count() create spans when instrumented."""
    from pyspark_otel.auto import instrument, uninstrument

    instrument(spark_local, create_spans=True, config=_PYTHON_SPAN_ONLY_CONFIG)
    try:
        df = spark_local.range(10)
        df.collect()
        df.count()

        spans = otel_env_local.get_finished_spans()
        span_names = [s.name for s in spans]
        assert any("collect" in name for name in span_names), f"Expected collect span, got: {span_names}"
        assert any("count" in name for name in span_names), f"Expected count span, got: {span_names}"
    finally:
        uninstrument(spark_local)


def test_uninstrument_restores_originals(spark_local, otel_env_local):
    """uninstrument() restores originals — no spans after."""
    from pyspark_otel.auto import instrument, uninstrument

    instrument(spark_local, create_spans=True, config=_PYTHON_SPAN_ONLY_CONFIG)
    uninstrument(spark_local)

    spark_local.sql("SELECT 1").collect()

    spans = otel_env_local.get_finished_spans()
    # No Python-side spans should be created after uninstrument
    assert len(spans) == 0, f"Expected no spans after uninstrument, got: {[s.name for s in spans]}"


def test_tag_injection_cleanup(spark_local, otel_env_local):
    """No leftover traceparent: tags after query completes."""
    from pyspark_otel.context import traced_spark

    with traced_spark(spark_local, "cleanup.test"):
        spark_local.sql("SELECT 1").collect()

    # After the context manager exits, there should be no traceparent tags
    tags = spark_local.getTags()
    traceparent_tags = [t for t in tags if "traceparent:" in t]
    assert len(traceparent_tags) == 0, f"Leftover traceparent tags: {traceparent_tags}"


def test_multiple_queries_distinct_spans(spark_local, otel_env_local):
    """Multiple queries produce distinct spans."""
    from pyspark_otel.auto import instrument, uninstrument

    instrument(spark_local, create_spans=True, config=_PYTHON_SPAN_ONLY_CONFIG)
    try:
        spark_local.sql("SELECT 1").collect()
        spark_local.sql("SELECT 2").collect()

        spans = otel_env_local.get_finished_spans()
        sql_spans = [s for s in spans if "spark.sql" in s.name]
        assert len(sql_spans) == 2, f"Expected 2 sql spans, got {len(sql_spans)}: {[s.name for s in spans]}"

        # Each SQL span should have a different span_id
        span_ids = [s.context.span_id for s in sql_spans]
        assert len(set(span_ids)) == 2, "SQL spans should have distinct span IDs"
    finally:
        uninstrument(spark_local)
