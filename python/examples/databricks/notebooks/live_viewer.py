# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks Python Product Signals
# MAGIC
# MAGIC All demo producers write to the same three Unity Catalog tables:
# MAGIC
# MAGIC - `${catalog}.${schema}.otel_spans`
# MAGIC - `${catalog}.${schema}.otel_logs`
# MAGIC - `${catalog}.${schema}.otel_metrics`

# COMMAND ----------

import time

from pyspark.sql import functions as F

dbutils = globals()["dbutils"]
display = globals()["display"]
spark = globals()["spark"]

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "otel")
dbutils.widgets.text("service_prefix", "oteldemo")
dbutils.widgets.text("lookback_minutes", "65")
dbutils.widgets.text("wait_timeout_seconds", "1800")

catalog = dbutils.widgets.get("catalog").strip() or "main"
schema = dbutils.widgets.get("schema").strip() or "otel"
service_prefix = dbutils.widgets.get("service_prefix").strip()
lookback_minutes = int(dbutils.widgets.get("lookback_minutes") or "65")
wait_timeout_seconds = int(dbutils.widgets.get("wait_timeout_seconds") or "1800")

tables = {
    "spans": "otel_spans",
    "logs": "otel_logs",
    "metrics": "otel_metrics",
}


def table_name(name: str) -> str:
    return f"`{catalog}`.`{schema}`.`{name}`"


def table_exists(name: str) -> bool:
    try:
        rows = spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}` LIKE '{name}'").collect()
    except Exception:
        return False
    return any(row.tableName == name for row in rows)


deadline = time.time() + wait_timeout_seconds
while True:
    missing = [name for name in tables.values() if not table_exists(name)]
    if not missing:
        break
    if time.time() > deadline:
        raise TimeoutError(f"Timed out waiting for signal tables: {', '.join(missing)}")
    print("Waiting for signal tables: " + ", ".join(missing))
    time.sleep(10)

recent = (F.col("date") >= F.date_sub(F.current_date(), 1)) & (
    F.col("time") >= F.expr(f"current_timestamp() - INTERVAL {lookback_minutes} MINUTES")
)
service = F.col("service_name").startswith(service_prefix) if service_prefix else F.lit(True)


def signal_stream(name: str):
    return spark.readStream.table(table_name(name)).where(recent).where(service)


def surface_col():
    return F.variant_get("resource.attributes", '$["databricks.surface"]', "string").alias("surface")


def target_endpoint_col():
    return F.variant_get("attributes", '$["databricks.model_serving.endpoint.name"]', "string").alias("target_endpoint")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Live Spans

# COMMAND ----------

display(
    signal_stream(tables["spans"]).select(
        "time",
        surface_col(),
        "service_name",
        "name",
        target_endpoint_col(),
        F.col("status.code").alias("status"),
        "trace_id",
        "span_id",
        "parent_span_id",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Live Logs

# COMMAND ----------

display(
    signal_stream(tables["logs"]).select(
        "time",
        surface_col(),
        "service_name",
        "severity_text",
        "event_name",
        F.col("body").cast("string").alias("body"),
        "trace_id",
        "span_id",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Live Metrics

# COMMAND ----------

metric_value = F.expr(
    """
    coalesce(
      cast(gauge.value AS DOUBLE),
      cast(`sum`.value AS DOUBLE),
      cast(histogram.sum AS DOUBLE),
      cast(exponential_histogram.sum AS DOUBLE),
      cast(summary.sum AS DOUBLE)
    )
    """
)

display(
    signal_stream(tables["metrics"]).select(
        "time",
        surface_col(),
        "service_name",
        "name",
        "metric_type",
        "unit",
        metric_value.alias("value"),
    )
)
