"""
Databricks Connect -> Classic cluster e2e tests with the JVM listener enabled.

This validates the release path where Python uses Spark Connect but the remote
Classic cluster still runs the JVM listener for SQL/job/stage/task telemetry.
"""

from __future__ import annotations

import time
from uuid import uuid4

import pytest

from pyspark_otel._optional_deps import optional_dependency_skip_reason
from tests.databricks.conftest import wait_for_query_rows

pytestmark = pytest.mark.databricks

try:
    from databricks.connect import DatabricksSession
except ImportError:
    pytest.skip(
        optional_dependency_skip_reason(
            "Databricks Connect Classic integration tests",
            extra="connect",
            packages=("databricks-connect",),
        ),
        allow_module_level=True,
    )


@pytest.fixture
def connect_classic(debug_env_name, cluster_id):
    """Create a Spark Connect session attached to the OTel-configured Classic cluster."""
    try:
        session = (
            DatabricksSession.builder
            .profile(debug_env_name)
            .clusterId(cluster_id)
            .getOrCreate()
        )
    except Exception as exc:
        if "pyspark and databricks-connect cannot be installed at the same time" in str(exc):
            pytest.skip("Databricks Connect integration unavailable with local pyspark/databricks-connect mix")
        raise
    yield session
    session.stop()


class TestConnectClassicJvmE2E:
    @staticmethod
    def _sql_literal(value: str) -> str:
        return "'" + value.replace("'", "''") + "'"

    def test_connect_python_parent_propagates_to_jvm_listener(
        self,
        connect_classic,
        sql_fetch_all,
        otel_table_names,
    ):
        """Python parent span -> Connect client span and JVM SQL/job/stage spans share one trace."""
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

        from pyspark_otel.connect import instrument_connect, uninstrument_connect
        from pyspark_otel.context import traced_spark
        from tests.conftest import _reset_otel_globals

        marker = f"connect_classic_{uuid4().hex[:12]}"
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))

        _reset_otel_globals()
        trace.set_tracer_provider(provider)
        try:
            uninstrument_connect(connect_classic)
            assert instrument_connect(connect_classic) is not None

            with traced_spark(connect_classic, "connect.classic.python.parent") as span:
                python_trace_id = format(span.get_span_context().trace_id, "032x")
                python_span_id = format(span.get_span_context().span_id, "016x")
                rows = connect_classic.sql(
                    f"SELECT '{marker}' AS marker, id, id * 2 AS doubled FROM range(200)"
                ).collect()

            assert rows and rows[0]["marker"] == marker

            local_spans = exporter.get_finished_spans()
            execute_spans = [span for span in local_spans if span.name == "spark.connect.ExecutePlan"]
            assert execute_spans, (
                f"No local spark.connect.ExecutePlan span emitted: {[span.name for span in local_spans]}"
            )
            assert format(execute_spans[-1].context.trace_id, "032x") == python_trace_id

            trace_rows = wait_for_query_rows(
                sql_fetch_all,
                f"""
WITH trace_rows AS (
SELECT
  name,
  span_id,
  parent_span_id,
  trace_id,
  start_time_unix_nano,
  variant_get(attributes, '$["spark.sql.execution.id"]', 'STRING') AS sql_execution_id
FROM {otel_table_names['traces']}
WHERE trace_id = {self._sql_literal(python_trace_id)}
)
SELECT *
FROM trace_rows
WHERE EXISTS (SELECT 1 FROM trace_rows WHERE name LIKE 'sql.query%')
  AND EXISTS (SELECT 1 FROM trace_rows WHERE name LIKE 'spark.job%')
  AND EXISTS (SELECT 1 FROM trace_rows WHERE name LIKE 'spark.stage%')
  AND EXISTS (SELECT 1 FROM trace_rows WHERE name LIKE 'spark.task%')
ORDER BY start_time_unix_nano
""",
                min_rows=4,
                timeout=120,
                label=f"Connect Classic JVM rows with trace_id {python_trace_id}",
            )
            names = [row["name"] for row in trace_rows]
            assert any(name.startswith("sql.query") for name in names), f"No sql.query span found: {names}"
            assert any(name.startswith("spark.job") for name in names), f"No spark.job span found: {names}"
            assert any(name.startswith("spark.stage") for name in names), f"No spark.stage span found: {names}"
            assert any(name.startswith("spark.task") for name in names), f"No spark.task span found: {names}"

            sql_rows = [row for row in trace_rows if row["name"].startswith("sql.query")]
            assert any(row["parent_span_id"] == python_span_id for row in sql_rows), (
                f"No sql.query span was parented to Python span {python_span_id}. Rows: {trace_rows}"
            )
            assert any(row["sql_execution_id"] for row in sql_rows), (
                f"No SQL execution ID found on Connect Classic sql.query rows. Rows: {trace_rows}"
            )

            span_map = {row["span_id"]: row for row in trace_rows}
            task_rows = [row for row in trace_rows if row["name"].startswith("spark.task")]
            assert any(
                (parent := span_map.get(row["parent_span_id"])) and parent["name"].startswith("spark.stage")
                for row in task_rows
            ), f"No Connect Classic spark.task span was parented to spark.stage. Rows: {trace_rows}"
        finally:
            uninstrument_connect(connect_classic)
            provider.shutdown()
            _reset_otel_globals()

    def test_connect_classic_jvm_logs_and_metrics_reach_backend(
        self,
        connect_classic,
        sql_fetch_all,
        otel_table_names,
    ):
        """The same Connect-attached Classic cluster emits JVM logs and metrics to the backend."""
        marker = f"connect_backend_{uuid4().hex[:12]}"
        start_ns = time.time_ns()
        connect_classic.sql(
            f"SELECT '{marker}' AS marker, SUM(id) AS total FROM range(500)"
        ).collect()

        log_rows = wait_for_query_rows(
            sql_fetch_all,
            f"""
SELECT body
FROM {otel_table_names['logs']}
WHERE time_unix_nano >= {start_ns}
  AND CAST(body AS STRING) LIKE '%Task%'
LIMIT 10
""",
            min_rows=1,
            timeout=120,
            label="Connect Classic JVM task logs",
        )
        assert log_rows

        metric_rows = wait_for_query_rows(
            sql_fetch_all,
            f"""
SELECT DISTINCT name
FROM {otel_table_names['metrics']}
WHERE time_unix_nano >= {start_ns}
LIMIT 50
""",
            min_rows=1,
            timeout=120,
            label="Connect Classic JVM metrics",
        )
        assert metric_rows
