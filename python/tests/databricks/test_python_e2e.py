"""
End-to-end tests: Python instrumentation -> JVM traces table.

Verifies that Python-side trace context propagation (traced_spark, instrument)
correctly parents JVM-side spans on a real Databricks cluster.

Requires:
- Pre-configured cluster (OTEL_TEST_CLUSTER_ID) with spark.extraListeners + JAR
- pytester fixtures for temporary catalog/schema
"""

from uuid import uuid4

import pytest

from tests.databricks.conftest import wait_for_query_rows

pytestmark = pytest.mark.databricks


class TestPythonE2E:

    def test_traced_spark_context_propagation(
        self, spark_with_otel, sql_fetch_all, otel_table_names
    ):
        """Python parent span ID appears as parent in JVM traces table."""
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

        from pyspark_otel.context import traced_spark

        # Set up Python-side tracing to capture the parent span ID
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        from tests.conftest import _reset_otel_globals
        _reset_otel_globals()
        trace.set_tracer_provider(provider)

        try:
            with traced_spark(spark_with_otel, "python.parent") as span:
                python_trace_id = format(span.get_span_context().trace_id, "032x")
                python_span_id = format(span.get_span_context().span_id, "016x")
                spark_with_otel.sql("SELECT id FROM range(50)").collect()

            # Wait for JVM spans with our Python trace ID to land in UC.
            rows = wait_for_query_rows(
                sql_fetch_all,
                f"SELECT name, span_id, parent_span_id, trace_id "
                f"FROM {otel_table_names['traces']} "
                f"WHERE trace_id = '{python_trace_id}' "
                f"ORDER BY start_time_unix_nano",
                min_rows=1,
                timeout=90,
                label=f"JVM spans with trace_id {python_trace_id}",
            )

            assert len(rows) > 0, (
                f"No JVM spans found with Python trace_id {python_trace_id}. "
                f"Context propagation may not be working."
            )

            # The SQL span should have the Python span as parent
            sql_rows = [r for r in rows if r["name"].startswith("sql.query")]
            assert sql_rows, f"No sql.query span found for propagated trace_id {python_trace_id}"
            assert sql_rows[0]["parent_span_id"] == python_span_id, (
                f"SQL span parent {sql_rows[0]['parent_span_id']} != "
                f"Python span {python_span_id}"
            )
        finally:
            provider.shutdown()
            _reset_otel_globals()

    def test_instrument_with_create_spans(
        self, spark_with_otel, sql_fetch_all, otel_table_names
    ):
        """instrument() with create_spans=True persists Python spans on Databricks."""
        from pyspark_otel.auto import instrument, uninstrument

        marker = f"otel_py_create_{uuid4().hex}"

        try:
            instrument(spark_with_otel, create_spans=True)
            spark_with_otel.sql(f"SELECT '{marker}' AS marker").collect()
            uninstrument(spark_with_otel)

            rows = wait_for_query_rows(
                sql_fetch_all,
                "SELECT name, trace_id, span_id, "
                "variant_get(attributes, '$[\"db.query.text\"]', 'STRING') AS query_text "
                f"FROM {otel_table_names['traces']} "
                "WHERE name = 'spark.sql' "
                "AND variant_get(attributes, '$[\"db.query.text\"]', 'STRING') "
                f"LIKE '%{marker}%'",
                min_rows=1,
                timeout=90,
                label=f"Python spark.sql span with marker {marker}",
            )
            assert rows[0]["trace_id"], "Python spark.sql span did not persist trace_id"
            assert rows[0]["span_id"], "Python spark.sql span did not persist span_id"
            assert marker in rows[0]["query_text"]
        finally:
            uninstrument(spark_with_otel)
