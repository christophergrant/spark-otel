# Databricks notebook source
# ruff: noqa: F821

from __future__ import annotations

import json
import time
from collections.abc import Callable
from typing import Any

from databricks.sdk import WorkspaceClient

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "otel")
dbutils.widgets.text("registered_model_name", "main.otel.otel_python_demo_model")
dbutils.widgets.text("endpoint_name", "otel-python-demo-model-serving")

catalog = dbutils.widgets.get("catalog").strip() or "main"
schema = dbutils.widgets.get("schema").strip() or "otel"
registered_model_name = dbutils.widgets.get("registered_model_name").strip()
endpoint_name = dbutils.widgets.get("endpoint_name").strip()

summary: dict[str, Any] = {
    "catalog": catalog,
    "schema": schema,
    "registered_model_name": registered_model_name,
    "endpoint_name": endpoint_name,
    "tables": {},
}


def _not_found(exc: Exception) -> bool:
    message = str(exc)
    return "RESOURCE_DOES_NOT_EXIST" in message or "NOT_FOUND" in message or "does not exist" in message.lower()


def _best_effort(label: str, action: Callable[[], Any]) -> str:
    try:
        action()
        return "deleted"
    except Exception as exc:
        if _not_found(exc):
            return "missing"
        return f"failed: {type(exc).__name__}: {exc}"


def _quote_identifier(value: str) -> str:
    return f"`{value.replace('`', '``')}`"


def _wait_for_endpoint_delete(workspace: WorkspaceClient, name: str) -> None:
    deadline = time.time() + 600
    while time.time() < deadline:
        try:
            workspace.serving_endpoints.get(name)
        except Exception as exc:
            if _not_found(exc):
                return
            raise
        time.sleep(10)


workspace = WorkspaceClient()
if endpoint_name:
    summary["serving_endpoint"] = _best_effort(
        "serving_endpoint",
        lambda: workspace.serving_endpoints.delete(endpoint_name),
    )
    if summary["serving_endpoint"] == "deleted":
        _wait_for_endpoint_delete(workspace, endpoint_name)

if registered_model_name:
    summary["registered_model"] = _best_effort(
        "registered_model",
        lambda: workspace.registered_models.delete(registered_model_name),
    )

for table_name in ("otel_spans", "otel_logs", "otel_metrics"):
    fq_table = f"{_quote_identifier(catalog)}.{_quote_identifier(schema)}.{_quote_identifier(table_name)}"
    try:
        spark.sql(f"DROP TABLE IF EXISTS {fq_table}")
        summary["tables"][table_name] = "dropped"
    except Exception as exc:
        summary["tables"][table_name] = f"failed: {type(exc).__name__}: {exc}"

print(json.dumps(summary, indent=2, sort_keys=True))
dbutils.notebook.exit(json.dumps(summary, sort_keys=True))
