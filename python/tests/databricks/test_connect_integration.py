"""
Integration test: Connect-only Python features on Databricks serverless.

Tests DatabricksResourceDetector, SerializableResource, and the Connect
interceptor against a real serverless session. No JVM listener JAR needed.

Run with:
    python scripts/run_databricks_tests.py
"""

import pytest

from pyspark_otel._optional_deps import optional_dependency_skip_reason

pytestmark = pytest.mark.databricks

try:
    from databricks.connect import DatabricksSession
except ImportError:
    pytest.skip(
        optional_dependency_skip_reason(
            "Databricks Connect integration tests",
            extra="connect",
            packages=("databricks-connect",),
        ),
        allow_module_level=True,
    )


@pytest.fixture(scope="module")
def spark(debug_env_name):
    """Create a serverless Spark Connect session."""
    try:
        session = (
            DatabricksSession.builder
            .profile(debug_env_name)
            .serverless(True)
            .getOrCreate()
        )
    except Exception as exc:
        if "pyspark and databricks-connect cannot be installed at the same time" in str(exc):
            pytest.skip("Databricks Connect integration unavailable with local pyspark/databricks-connect mix")
        raise
    yield session
    session.stop()


class TestDatabricksResourceDetector:

    def test_detects_workspace_attributes(self, spark):
        from pyspark_otel.resource import DatabricksResourceDetector

        detector = DatabricksResourceDetector(spark)
        attrs = detector.detect_attributes()

        assert len(attrs) > 0, f"Detector returned no attributes: {attrs}"
        assert attrs["databricks.compute.type"] == "serverless"
        assert attrs["databricks.surface"] == "serverless"
        assert attrs.get("spark.app.id"), f"Expected a Connect session id as spark.app.id. Attrs: {attrs}"

        for k, v in sorted(attrs.items()):
            print(f"  {k} = {v}")

    def test_detect_returns_otel_resource(self, spark):
        from opentelemetry.sdk.resources import Resource

        from pyspark_otel.resource import DatabricksResourceDetector

        detector = DatabricksResourceDetector(spark)
        resource = detector.detect()

        assert isinstance(resource, Resource)
        assert len(resource.attributes) > 0

    def test_detect_without_session_uses_env(self):
        from pyspark_otel.resource import DatabricksResourceDetector

        detector = DatabricksResourceDetector()
        attrs = detector.detect_attributes()
        assert isinstance(attrs, dict)


class TestSerializableResource:

    def test_roundtrip_pickle(self, spark):
        from pyspark_otel.resource import DatabricksResourceDetector, SerializableResource

        resource = DatabricksResourceDetector(spark).detect()
        sr = SerializableResource.from_resource(resource)

        pickled = sr.to_pickle()
        restored = SerializableResource.from_pickle(pickled)

        assert restored == sr
        assert restored.to_resource().attributes == resource.attributes

    def test_roundtrip_json(self, spark):
        from pyspark_otel.resource import DatabricksResourceDetector, SerializableResource

        resource = DatabricksResourceDetector(spark).detect()
        sr = SerializableResource.from_resource(resource)

        json_str = sr.to_json()
        restored = SerializableResource.from_json(json_str)

        assert restored == sr

    def test_serializable_resource_to_dict(self, spark):
        """SerializableResource round-trips through dict without executor."""
        from pyspark_otel.resource import DatabricksResourceDetector, SerializableResource

        resource = DatabricksResourceDetector(spark).detect()
        sr = SerializableResource.from_resource(resource)

        d = sr.to_dict()
        restored = SerializableResource.from_dict(d)

        assert restored == sr
        assert len(restored.attributes) > 0


class TestConnectInstrumentation:

    def test_basic_query_works(self, spark):
        """Basic serverless query works without instrumentation."""
        result = spark.sql("SELECT 42 AS answer").collect()
        assert result[0]["answer"] == 42

    def test_traced_spark_creates_span(self, spark):
        """traced_spark() creates a span with the right name."""
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

        from pyspark_otel.context import traced_spark

        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))

        # Force our provider as the global one so traced_spark's get_tracer() uses it
        from tests.conftest import _reset_otel_globals
        _reset_otel_globals()
        trace.set_tracer_provider(provider)

        try:
            with traced_spark(spark, "integration.child") as span:
                trace_id = format(span.get_span_context().trace_id, "032x")
                spark.sql("SELECT 1").collect()

            spans = exporter.get_finished_spans()
            names = [s.name for s in spans]
            assert "integration.child" in names, f"Expected integration.child span. Got: {names}"
            assert trace_id, "trace_id should be non-empty"
        finally:
            provider.shutdown()
            _reset_otel_globals()

    def test_connect_interceptor_creates_execute_plan_span(self, spark):
        """The Spark Connect interceptor emits a CLIENT span for a real serverless query."""
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

        from pyspark_otel.connect import instrument_connect, uninstrument_connect
        from tests.conftest import _reset_otel_globals

        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))

        _reset_otel_globals()
        trace.set_tracer_provider(provider)
        try:
            uninstrument_connect(spark)
            interceptor = instrument_connect(spark)
            assert interceptor is not None, "Spark Connect interceptor was not installed"

            result = spark.sql("SELECT 43 AS answer").collect()
            assert result[0]["answer"] == 43

            spans = exporter.get_finished_spans()
            execute_spans = [s for s in spans if s.name == "spark.connect.ExecutePlan"]
            assert execute_spans, f"No spark.connect.ExecutePlan span emitted. Spans: {[s.name for s in spans]}"
            assert execute_spans[-1].context.trace_id
            assert execute_spans[-1].context.span_id
        finally:
            uninstrument_connect(spark)
            provider.shutdown()
            _reset_otel_globals()

    def test_addtag_propagates_traceparent(self, spark):
        """addTag/removeTag with traceparent works on Connect session."""
        tp = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
        try:
            spark.addTag(f"traceparent:{tp}")
            tags = spark.getTags()
            assert any(tp in t for t in tags), f"traceparent tag not found in {tags}"
        finally:
            try:
                spark.removeTag(f"traceparent:{tp}")
            except Exception:
                pass
