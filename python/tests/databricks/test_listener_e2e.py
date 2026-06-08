"""
End-to-end tests: JVM-side OtelSparkListener -> UC tables.

Verifies that running SQL queries on a Databricks cluster with the listener
configured results in actual trace/log/metric data landing in Unity Catalog tables.

Requires:
- Pre-configured cluster (OTEL_TEST_CLUSTER_ID) with spark.extraListeners + JAR
- pytester fixtures for temporary catalog/schema
"""

import time
import uuid

import pytest

from tests.databricks.conftest import wait_for_query_rows

pytestmark = pytest.mark.databricks


class TestListenerE2E:
    @staticmethod
    def _sql_literal(value: str) -> str:
        return "'" + value.replace("'", "''") + "'"

    @staticmethod
    def _conf_value(spark, key: str) -> str:
        try:
            return str(spark.conf.get(key) or "").strip()
        except Exception:
            return ""

    def _trace_rows_for_marker(self, sql_fetch_all, traces_table: str, marker: str):
        return wait_for_query_rows(
            sql_fetch_all,
            f"""
WITH marked_trace AS (
  SELECT trace_id
  FROM {traces_table}
  WHERE name LIKE 'sql.query%'
    AND (
      variant_get(attributes, '$["db.query.text"]', 'STRING') LIKE {self._sql_literal(f"%{marker}%")}
      OR variant_get(attributes, '$["spark.sql.description"]', 'STRING') LIKE {self._sql_literal(f"%{marker}%")}
      OR CAST(attributes AS STRING) LIKE {self._sql_literal(f"%{marker}%")}
    )
  ORDER BY start_time_unix_nano DESC
  LIMIT 1
)
SELECT
  name,
  span_id,
  parent_span_id,
  trace_id,
  variant_get(attributes, '$["spark.sql.execution.id"]', 'STRING') AS sql_execution_id
FROM {traces_table}
WHERE trace_id IN (SELECT trace_id FROM marked_trace)
ORDER BY start_time_unix_nano
""",
            min_rows=4,
            timeout=90,
            label=f"trace rows for marker {marker}",
        )

    def test_sql_query_produces_spans_in_traces_table(
        self, spark_with_otel, sql_fetch_all, otel_table_names
    ):
        """SQL query -> spans appear in traces table (sql.query, spark.job, spark.stage)."""
        marker = f"e2e_{uuid.uuid4().hex[:8]}"
        spark_with_otel.sql(f"SELECT '{marker}' AS marker, id FROM range(100)").collect()

        rows = self._trace_rows_for_marker(sql_fetch_all, otel_table_names["traces"], marker)
        names = [r["name"] for r in rows]

        assert any(n.startswith("sql.query") for n in names), f"No sql.query span found. Spans: {names}"
        assert any(n.startswith("spark.job") for n in names), f"No spark.job span found. Spans: {names}"
        assert any(n.startswith("spark.stage") for n in names), f"No spark.stage span found. Spans: {names}"
        assert any(n.startswith("spark.task") for n in names), f"No spark.task span found. Spans: {names}"
        sql_execution_ids = [r["sql_execution_id"] for r in rows if r["name"].startswith("sql.query")]
        assert any(sql_execution_ids), f"No SQL execution ID found on sql.query rows. Rows: {rows}"

    def test_trace_hierarchy_parent_links(
        self, spark_with_otel, sql_fetch_all, otel_table_names
    ):
        """Trace hierarchy: parent_span_id links are correct."""
        marker = f"hierarchy_{uuid.uuid4().hex[:8]}"
        spark_with_otel.sql(f"SELECT '{marker}' AS marker, id, id * 2 FROM range(50)").collect()
        rows = self._trace_rows_for_marker(sql_fetch_all, otel_table_names["traces"], marker)

        span_map = {r["span_id"]: r for r in rows}

        sql_rows = [r for r in rows if r["name"].startswith("sql.query")]
        assert sql_rows, f"No sql.query span found in marked trace. Spans: {[r['name'] for r in rows]}"

        job_rows = [r for r in rows if r["name"].startswith("spark.job")]
        assert job_rows, f"No spark.job span found in marked trace. Spans: {[r['name'] for r in rows]}"
        job_with_sql_parent = [
            job for job in job_rows
            if (parent := span_map.get(job["parent_span_id"])) and parent["name"].startswith("sql.query")
        ]
        assert job_with_sql_parent, f"No spark.job span parented to sql.query. Rows: {rows}"

        stage_rows = [r for r in rows if r["name"].startswith("spark.stage")]
        assert stage_rows, f"No spark.stage span found in marked trace. Spans: {[r['name'] for r in rows]}"
        stage_with_job_parent = [
            stage for stage in stage_rows
            if (parent := span_map.get(stage["parent_span_id"])) and parent["name"].startswith("spark.job")
        ]
        assert stage_with_job_parent, f"No spark.stage span parented to spark.job. Rows: {rows}"

        task_rows = [r for r in rows if r["name"].startswith("spark.task")]
        assert task_rows, f"No spark.task span found in marked trace. Spans: {[r['name'] for r in rows]}"
        task_with_stage_parent = [
            task for task in task_rows
            if (parent := span_map.get(task["parent_span_id"])) and parent["name"].startswith("spark.stage")
        ]
        assert task_with_stage_parent, f"No spark.task span parented to spark.stage. Rows: {rows}"

    def test_task_logs_in_logs_table(
        self, spark_with_otel, sql_fetch_all, otel_table_names
    ):
        """Task logs appear in logs table."""
        start_ns = time.time_ns()
        spark_with_otel.sql("SELECT COUNT(*) FROM range(100)").collect()

        rows = wait_for_query_rows(
            sql_fetch_all,
            f"SELECT body FROM {otel_table_names['logs']} "
            f"WHERE time_unix_nano >= {start_ns} AND CAST(body AS STRING) LIKE '%Task%' LIMIT 10",
            min_rows=1,
            timeout=90,
            label="task logs from this test run",
        )
        assert rows

    def test_app_start_log_exists(
        self, spark_with_otel, sql_fetch_all, otel_table_names
    ):
        """Application start log exists for the current Spark application."""
        app_id = self._conf_value(spark_with_otel, "spark.app.id")
        assert app_id, "spark.app.id was not available for the OTel-configured cluster"

        rows = wait_for_query_rows(
            sql_fetch_all,
            f"SELECT body FROM {otel_table_names['logs']} "
            "WHERE CAST(body AS STRING) LIKE '%application started%' "
            f"AND variant_get(resource.attributes, '$[\"spark.app.id\"]', 'STRING') = {self._sql_literal(app_id)} "
            "LIMIT 5",
            min_rows=1,
            timeout=90,
            label=f"application start log for Spark app {app_id}",
        )
        assert rows

    def test_metrics_in_metrics_table(
        self, spark_with_otel, sql_fetch_all, otel_table_names
    ):
        """Metrics appear in metrics table."""
        start_ns = time.time_ns()
        spark_with_otel.sql("SELECT SUM(id) FROM range(1000)").collect()

        rows = wait_for_query_rows(
            sql_fetch_all,
            f"SELECT DISTINCT name FROM {otel_table_names['metrics']} "
            f"WHERE time_unix_nano >= {start_ns} LIMIT 50",
            min_rows=1,
            timeout=90,
            label="metric rows from this test run",
        )
        names = [r["name"] for r in rows]
        assert len(names) > 0, "No metrics found in metrics table"
