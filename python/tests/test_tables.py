"""Tests for pyspark_otel.tables."""

import pytest

from pyspark_otel.tables import ensure_otel_tables, ensure_table
from tests.fakes import RecordingSparkSession as FakeSparkSession


def test_ensure_table_uses_v2_schema_by_default():
    spark = FakeSparkSession()

    table = ensure_table(spark, "main", "otel", "otel_spans", "traces")

    assert table == "main.otel.otel_spans"
    assert len(spark.queries) == 1
    assert "CREATE TABLE IF NOT EXISTS `main`.`otel`.`otel_spans`" in spark.queries[0]
    assert "'otel.schemaVersion' = 'v2'" in spark.queries[0]
    assert "attributes VARIANT" in spark.queries[0]


def test_metrics_v2_schema_uses_top_level_timestamps_only():
    spark = FakeSparkSession()

    ensure_table(spark, "main", "otel", "otel_metrics", "metrics")

    ddl = spark.queries[0]
    assert "start_time_unix_nano LONG" in ddl
    assert "time_unix_nano LONG" in ddl
    assert "gauge STRUCT<\n    value: DOUBLE" in ddl
    assert "sum STRUCT<\n    value: DOUBLE" in ddl
    assert "histogram STRUCT<\n    count: LONG" in ddl
    assert "summary STRUCT<\n    count: LONG" in ddl


def test_ensure_table_rejects_v1_schema():
    spark = FakeSparkSession()

    with pytest.raises(ValueError, match="Only 'v2' is supported"):
        ensure_table(spark, "main", "otel", "otel_spans", "traces", schema_version="v1")


def test_ensure_table_rejects_unsafe_uc_identifier():
    spark = FakeSparkSession()

    with pytest.raises(ValueError, match="Unsupported UC table"):
        ensure_table(spark, "main", "otel", "otel_spans; DROP TABLE x", "traces")

    assert spark.queries == []


def test_ensure_otel_tables_creates_all_v2_tables():
    spark = FakeSparkSession()

    tables = ensure_otel_tables(spark, "main", "otel")

    assert tables == {
        "logs": "main.otel.otel_logs",
        "traces": "main.otel.otel_spans",
        "metrics": "main.otel.otel_metrics",
    }
    assert len(spark.queries) == 3
