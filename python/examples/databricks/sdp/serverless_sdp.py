# Databricks notebook source
# ruff: noqa: F821

from pyspark import pipelines as dp
from pyspark.sql.functions import expr, lit, to_timestamp, when
from pyspark.sql.types import LongType, StringType, StructField, StructType

from pyspark_otel.sdp import instrument_sdp

CATALOG = spark.conf.get("spark.otel.demo.catalog", "main")
SCHEMA = spark.conf.get("spark.otel.demo.schema", "otel")
SERVICE_NAME = spark.conf.get("spark.otel.demo.sdp.service_name", "oteldemoserverlesssdp")
TABLE_NAME = spark.conf.get("spark.otel.demo.sdp.table_name", "python_databricks_sdp")

instrument_sdp(
    CATALOG,
    SCHEMA,
    traces_table="otel_spans",
    logs_table="otel_logs",
    metrics_table="otel_metrics",
    service_name=SERVICE_NAME,
    instrument_streaming=False,
)

schema = StructType(
    [
        StructField("id", LongType(), True),
        StructField("event_ts", StringType(), True),
        StructField("ingest_ts", StringType(), True),
        StructField("processed_ts", StringType(), True),
        StructField("payload", StringType(), True),
    ]
)


@dp.table(name=TABLE_NAME)
def python_databricks_sdp():
    source = (
        spark.createDataFrame(
            [
                (1, "2026-03-08T10:00:00Z", "2026-03-08T10:10:00Z", "2026-03-08T10:20:00Z", "alpha"),
                (2, "2026-03-08T10:01:00Z", "2026-03-08T10:11:00Z", "2026-03-08T10:21:00Z", "beta"),
                (3, "2026-03-08T10:02:00Z", "2026-03-08T10:12:00Z", "2026-03-08T10:22:00Z", "gamma"),
            ],
            schema=schema,
        )
        .withColumn("event_ts", to_timestamp("event_ts"))
        .withColumn("ingest_ts", to_timestamp("ingest_ts"))
        .withColumn("processed_ts", to_timestamp("processed_ts"))
    )

    observed = source.observe(
        "python_databricks_status",
        expr("count(*)").alias("row_count"),
        expr("percentile_approx(cast(ingest_ts as bigint) - cast(event_ts as bigint), 0.5, 10000)").alias(
            "median_event_to_ingest_seconds"
        ),
        expr("percentile_approx(cast(processed_ts as bigint) - cast(event_ts as bigint), 0.5, 10000)").alias(
            "median_event_to_processed_seconds"
        ),
    )

    return (
        observed.withColumn("event_to_ingest_seconds", expr("cast(ingest_ts as bigint) - cast(event_ts as bigint)"))
        .withColumn("event_to_processed_seconds", expr("cast(processed_ts as bigint) - cast(event_ts as bigint)"))
        .withColumn(
            "pipeline_status",
            when(expr("cast(processed_ts as bigint) - cast(event_ts as bigint) <= 1800"), lit("healthy")).otherwise(
                lit("lagging")
            ),
        )
        .withColumn("demo_use_case", lit("python_databricks"))
    )
