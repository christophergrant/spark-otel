# Databricks notebook source
"""Single-task Serverless console-mode smoke for stdout console exporters."""

from __future__ import annotations

import io
import json
import logging
import sys
import time

from opentelemetry import trace

from pyspark_otel import explain_config, instrument

dbutils = globals().get("dbutils")
spark = globals()["spark"]


def _widget(name: str, default: str = "") -> str:
    if dbutils is None:
        return default
    try:
        return str(dbutils.widgets.get(name))
    except Exception:
        return default


class TeeStdout(io.TextIOBase):
    def __init__(self, wrapped):
        self._wrapped = wrapped
        self._buffer = io.StringIO()

    def write(self, value):
        self._buffer.write(value)
        return self._wrapped.write(value)

    def flush(self):
        self._wrapped.flush()

    def getvalue(self) -> str:
        return self._buffer.getvalue()


release_id = _widget("release_id", f"console_{int(time.time())}")
service_name = f"pyspark-otel-console-e2e-{release_id}"
logger_name = "pyspark_otel.console_e2e"
log_message = f"pyspark-otel console log {release_id}"
manual_span_name = f"pyspark.otel.console.manual.{release_id}"
sql_marker = f"pyspark-otel-console-sql-{release_id}"

original_stdout = sys.stdout
tee_stdout = TeeStdout(original_stdout)
sys.stdout = tee_stdout
handle = None

try:
    plan = explain_config(
        spark,
        console=True,
        signals=("traces", "logs"),
        service_name=service_name,
    ).as_dict()
    print("CONSOLE_PLAN_JSON=" + json.dumps(plan, sort_keys=True, default=str))

    handle = instrument(
        spark,
        console=True,
        signals=("traces", "logs"),
        service_name=service_name,
    )

    logger = logging.getLogger(logger_name)
    logger.setLevel(logging.INFO)
    logger.warning(log_message)

    tracer = trace.get_tracer("pyspark_otel.console_e2e")
    with tracer.start_as_current_span(manual_span_name):
        row = spark.sql(f"SELECT '{sql_marker}' AS marker").collect()[0]

    if row["marker"] != sql_marker:
        raise AssertionError(f"unexpected SQL marker: {row['marker']!r}")

    provider = trace.get_tracer_provider()
    force_flush = getattr(provider, "force_flush", None)
    if callable(force_flush):
        try:
            force_flush(timeout_millis=5000)
        except TypeError:
            force_flush()
    sys.stdout.flush()
    time.sleep(1)
finally:
    if handle is not None:
        handle.close()
    sys.stdout = original_stdout

stdout_payload = tee_stdout.getvalue()
checks = {
    "plan_console": bool(plan.get("console")),
    "plan_exporter_console": plan.get("exporter") == "console",
    "plan_signals": tuple(plan.get("signals", ())) == ("traces", "logs"),
    "manual_trace_console": manual_span_name in stdout_payload,
    "spark_sql_trace_console": "spark.sql" in stdout_payload and sql_marker in stdout_payload,
    "log_console": log_message in stdout_payload,
}
missing = [name for name, ok in checks.items() if not ok]
if missing:
    raise AssertionError(f"console e2e checks failed: {missing}")

result = {
    "task": "console_e2e",
    "release_id": release_id,
    "service_name": service_name,
    "checks": checks,
    "stdout_excerpt": stdout_payload[-12000:],
}

if dbutils is not None:
    dbutils.notebook.exit(json.dumps(result, sort_keys=True))
print(json.dumps(result, sort_keys=True))
