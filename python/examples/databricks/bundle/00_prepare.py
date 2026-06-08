# Databricks notebook source
# ruff: noqa: F821

import json

from databricks.sdk import WorkspaceClient

from pyspark_otel.tables import ensure_otel_tables

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "otel")
dbutils.widgets.text("service_prefix", "oteldemo")
dbutils.widgets.text("viewer_path", "")
dbutils.widgets.text("app_name", "")

catalog = dbutils.widgets.get("catalog").strip() or "main"
schema = dbutils.widgets.get("schema").strip() or "otel"
service_prefix = dbutils.widgets.get("service_prefix").strip() or "oteldemo"
viewer_path = dbutils.widgets.get("viewer_path").strip()
app_name = dbutils.widgets.get("app_name").strip()

tables = ensure_otel_tables(spark, catalog, schema)


def _quoted(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def _grant_app_access() -> dict[str, str]:
    if not app_name:
        return {}
    last_error = ""
    try:
        app = WorkspaceClient().apps.get(app_name)
        candidates = [
            str(getattr(app, "service_principal_client_id", "") or "").strip(),
            str(getattr(app, "service_principal_id", "") or "").strip(),
            str(getattr(app, "service_principal_name", "") or "").strip(),
        ]
        for principal in [candidate for candidate in candidates if candidate]:
            try:
                principal_sql = _quoted(principal)
                spark.sql(f"GRANT USE CATALOG ON CATALOG {_quoted(catalog)} TO {principal_sql}")
                spark.sql(f"GRANT USE SCHEMA ON SCHEMA {_quoted(catalog)}.{_quoted(schema)} TO {principal_sql}")
                for table_name in ("otel_spans", "otel_logs", "otel_metrics"):
                    spark.sql(
                        f"GRANT SELECT, MODIFY ON TABLE {_quoted(catalog)}.{_quoted(schema)}.{_quoted(table_name)} "
                        f"TO {principal_sql}"
                    )
                return {"app_service_principal": principal, "app_grants": "ok"}
            except Exception as exc:
                last_error = f"{principal}: {type(exc).__name__}: {exc}"
    except Exception as exc:
        last_error = f"{type(exc).__name__}: {exc}"
    return {"app_grants": last_error or "no app service principal found"}


summary = {
    "catalog": catalog,
    "schema": schema,
    "service_prefix": service_prefix,
    "viewer_path": viewer_path,
    "app_name": app_name,
    "tables": tables,
    "next_steps": [
        "Open the live viewer notebook and run all cells.",
        "Run this launch job again whenever you want to refresh the live demo data.",
    ],
}
summary.update(_grant_app_access())

print(json.dumps(summary, indent=2, sort_keys=True))
dbutils.notebook.exit(json.dumps(summary, sort_keys=True))
