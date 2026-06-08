# Databricks notebook source
# ruff: noqa: F821

import datetime as dt
import json

from databricks.sdk import WorkspaceClient

dbutils.widgets.text("app_name", "")

app_name = dbutils.widgets.get("app_name").strip()
if not app_name:
    raise ValueError("app_name is required")

w = WorkspaceClient()
app = w.apps.get(app_name)

compute_status_obj = getattr(app, "compute_status", "")
compute_state = str(
    getattr(
        getattr(compute_status_obj, "state", ""),
        "value",
        getattr(compute_status_obj, "state", ""),
    )
)
action = "already_active"
if compute_state.upper() != "ACTIVE":
    app = w.apps.start_and_wait(app_name, timeout=dt.timedelta(minutes=10))
    action = "started"

summary = {
    "action": action,
    "app_name": app_name,
    "url": getattr(app, "url", ""),
    "status": str(getattr(app, "app_status", "")),
    "compute_status": str(getattr(app, "compute_status", "")),
}

print(json.dumps(summary, indent=2, sort_keys=True, default=str))
dbutils.notebook.exit(json.dumps(summary, sort_keys=True, default=str))
