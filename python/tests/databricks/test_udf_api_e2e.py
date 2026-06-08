"""
Databricks smoke test for UDF APIs that should carry trace context on executors.

Covers:
- pandas_udf
- applyInArrow
- mapInPandas
"""

from uuid import uuid4

import pytest

from pyspark_otel.udf import (
    trace_headers,
    traced_apply_in_arrow,
    traced_map_in_pandas,
    traced_pandas_udf,
)
from tests.databricks.conftest import wait_for_query_rows

pd = pytest.importorskip("pandas")
pa = pytest.importorskip("pyarrow")

pytestmark = pytest.mark.databricks


class TestUdfApiE2E:
    @staticmethod
    def _assert_expected_tp(values, expected, api_name):
        assert expected in values, (
            f"{api_name} did not receive expected traceparent. "
            f"expected={expected}, observed={sorted(values)}"
        )

    def test_trace_headers_for_pandas_udf_apply_in_arrow_map_in_pandas(
        self,
        spark_with_otel,
        sql_fetch_all,
        otel_table_names,
    ):
        trace_id = uuid4().hex
        span_id = uuid4().hex[:16]
        expected_tp = f"00-{trace_id}-{span_id}-01"
        expected_span_names = {
            "udf.e2e.pandas",
            "udf.e2e.map_in_pandas",
            "udf.e2e.apply_in_arrow",
        }

        tag_set = False
        localprop_set = False
        try:
            # Prefer addTag() (works on Connect). Fall back to local property path.
            try:
                spark_with_otel.addTag(f"traceparent:{expected_tp}")
                tag_set = True
            except Exception:
                spark_with_otel.sparkContext.setLocalProperty("traceparent", expected_tp)
                localprop_set = True

            df = spark_with_otel.createDataFrame(
                [(1, 10), (1, 20), (2, 30)],
                ["id", "value"],
            )

            @traced_pandas_udf("string", span_name="udf.e2e.pandas")
            def tp_pandas_udf(col: pd.Series) -> pd.Series:
                tp = trace_headers().get("traceparent", "")
                return pd.Series([tp] * len(col))

            pandas_values = {
                r["tp"]
                for r in df.select(tp_pandas_udf("value").alias("tp")).distinct().collect()
            }
            self._assert_expected_tp(pandas_values, expected_tp, "pandas_udf")

            def map_batches_impl(iterator):
                for pdf in iterator:
                    tp = trace_headers().get("traceparent", "")
                    out = pdf.copy()
                    out["tp"] = tp
                    yield out

            map_batches = traced_map_in_pandas(
                map_batches_impl,
                span_name="udf.e2e.map_in_pandas",
            )

            map_schema = "id long, value long, tp string"
            map_values = {
                r["tp"]
                for r in df.mapInPandas(map_batches, schema=map_schema)
                .select("tp")
                .distinct()
                .collect()
            }
            self._assert_expected_tp(map_values, expected_tp, "mapInPandas")

            grouped = df.groupBy("id")
            if not hasattr(grouped, "applyInArrow"):
                pytest.skip("applyInArrow is not available in this Spark version")

            def apply_arrow_impl(batch: pa.Table) -> pa.Table:
                tp = trace_headers().get("traceparent", "")
                return batch.append_column("tp", pa.array([tp] * batch.num_rows, type=pa.string()))

            apply_arrow = traced_apply_in_arrow(
                apply_arrow_impl,
                span_name="udf.e2e.apply_in_arrow",
            )

            arrow_schema = "id long, value long, tp string"
            arrow_values = {
                r["tp"]
                for r in grouped.applyInArrow(apply_arrow, schema=arrow_schema)
                .select("tp")
                .distinct()
                .collect()
            }
            self._assert_expected_tp(arrow_values, expected_tp, "applyInArrow")

        finally:
            if tag_set:
                try:
                    spark_with_otel.removeTag(f"traceparent:{expected_tp}")
                except Exception:
                    pass
            if localprop_set:
                try:
                    spark_with_otel.sparkContext.setLocalProperty("traceparent", None)
                except Exception:
                    pass

        rows = wait_for_query_rows(
            sql_fetch_all,
            "SELECT DISTINCT name "
            f"FROM {otel_table_names['traces']} "
            f"WHERE trace_id = '{trace_id}' "
            "AND name IN ("
            "'udf.e2e.pandas', "
            "'udf.e2e.map_in_pandas', "
            "'udf.e2e.apply_in_arrow'"
            ")",
            min_rows=len(expected_span_names),
            timeout=90,
            label=f"UDF wrapper spans with trace_id {trace_id}",
        )
        observed = {row["name"] for row in rows}
        assert expected_span_names <= observed
