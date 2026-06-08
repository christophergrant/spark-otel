# Databricks notebook source
# ruff: noqa: F821

import json
import logging

from opentelemetry import metrics

from pyspark_otel.auto import instrument, uninstrument
from pyspark_otel.context import traced_spark
from pyspark_otel.tables import ensure_otel_tables

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "otel")
dbutils.widgets.text("service_name", "oteldemoserverlesscpu")

catalog = dbutils.widgets.get("catalog").strip() or "main"
schema = dbutils.widgets.get("schema").strip() or "otel"
service_name = dbutils.widgets.get("service_name").strip() or "oteldemoserverlesscpu"

ensure_otel_tables(spark, catalog, schema)
instrument(spark, destination=f"{catalog}.{schema}", service_name=service_name)

logger = logging.getLogger("otel.demo.serverless_cpu")
logger.setLevel(logging.INFO)
meter = metrics.get_meter("otel.demo.serverless_cpu")
counter = meter.create_counter("demo.serverless_cpu.rows", unit="1")

summary = {
    "service": service_name,
    "tables": {
        "spans": f"{catalog}.{schema}.otel_spans",
        "logs": f"{catalog}.{schema}.otel_logs",
        "metrics": f"{catalog}.{schema}.otel_metrics",
    },
}

try:
    with traced_spark(spark, "demo.serverless_cpu.query"):
        row_count = spark.range(10000).where("id % 2 = 0").count()
        logger.info("serverless cpu pulse", extra={"rows": row_count})
        counter.add(row_count)
        summary["rows"] = row_count
finally:
    uninstrument(spark)

print(json.dumps(summary, indent=2, sort_keys=True))
dbutils.notebook.exit(json.dumps(summary, sort_keys=True))
