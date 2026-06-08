# Databricks notebook source
# ruff: noqa: F821

import json
import time

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "otel")
dbutils.widgets.text("service_prefix", "oteldemo")
dbutils.widgets.text("viewer_path", "")

catalog = dbutils.widgets.get("catalog").strip() or "main"
schema = dbutils.widgets.get("schema").strip() or "otel"
service_prefix = dbutils.widgets.get("service_prefix").strip() or "oteldemo"
viewer_path = dbutils.widgets.get("viewer_path").strip()

tables = {
    "spans": f"{catalog}.{schema}.otel_spans",
    "logs": f"{catalog}.{schema}.otel_logs",
    "metrics": f"{catalog}.{schema}.otel_metrics",
}


def _counts():
    like = service_prefix.replace("'", "''") + "%"
    return {
        "spans": [
            row.asDict()
            for row in spark.sql(
                f"""
                SELECT
                  variant_get(resource.attributes, '$["databricks.surface"]', 'STRING') AS surface,
                  service_name,
                  count(*) AS rows
                FROM {tables["spans"]}
                WHERE date >= current_date() - INTERVAL 1 DAY
                  AND service_name LIKE '{like}'
                GROUP BY surface, service_name
                ORDER BY rows DESC
                """
            ).collect()
        ],
        "logs": [
            row.asDict()
            for row in spark.sql(
                f"""
                SELECT
                  variant_get(resource.attributes, '$["databricks.surface"]', 'STRING') AS surface,
                  service_name,
                  count(*) AS rows
                FROM {tables["logs"]}
                WHERE date >= current_date() - INTERVAL 1 DAY
                  AND service_name LIKE '{like}'
                GROUP BY surface, service_name
                ORDER BY rows DESC
                """
            ).collect()
        ],
        "metrics": [
            row.asDict()
            for row in spark.sql(
                f"""
                SELECT
                  variant_get(resource.attributes, '$["databricks.surface"]', 'STRING') AS surface,
                  service_name,
                  count(*) AS rows
                FROM {tables["metrics"]}
                WHERE date >= current_date() - INTERVAL 1 DAY
                  AND service_name LIKE '{like}'
                GROUP BY surface, service_name
                ORDER BY rows DESC
                """
            ).collect()
        ],
    }


counts = {}
for _ in range(24):
    counts = _counts()
    if all(counts[signal] for signal in ("spans", "logs", "metrics")):
        break
    time.sleep(5)

summary = {
    "viewer_path": viewer_path,
    "tables": tables,
    "counts": counts,
}

print(json.dumps(summary, indent=2, sort_keys=True, default=str))
dbutils.notebook.exit(json.dumps(summary, sort_keys=True, default=str))
