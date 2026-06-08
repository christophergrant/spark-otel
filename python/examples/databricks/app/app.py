"""Minimal Databricks Apps telemetry sample using only the Python standard library."""

# ruff: noqa: E402, I001

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

CATALOG = os.getenv("OTEL_CATALOG", "main")
SCHEMA = os.getenv("OTEL_SCHEMA", "otel")
SERVICE_NAME = os.getenv("OTEL_SERVICE_NAME", "oteldemoapps")
PORT = int(os.getenv("DATABRICKS_APP_PORT", os.getenv("PORT", "8000")))


def _ensure_pyspark_otel() -> None:
    try:
        import pyspark_otel  # noqa: F401
        return
    except ImportError:
        wheel_path = os.getenv("PYSPARK_OTEL_WHEEL_PATH", "").strip()
        if not wheel_path:
            raise
        subprocess.check_call([sys.executable, "-m", "pip", "install", wheel_path])


_ensure_pyspark_otel()

from opentelemetry import metrics, trace
from opentelemetry._logs import get_logger_provider
from pyspark_otel.log_export import configure_log_export, unconfigure_log_export
from pyspark_otel.metric_export import configure_metric_export, unconfigure_metric_export
from pyspark_otel.trace_export import configure_trace_export, unconfigure_trace_export

DESTINATION = f"{CATALOG}.{SCHEMA}"

configure_trace_export(destination=DESTINATION, service_name=SERVICE_NAME)
configure_log_export(destination=DESTINATION, service_name=SERVICE_NAME)
configure_metric_export(destination=DESTINATION, service_name=SERVICE_NAME)

logger = logging.getLogger("otel.demo.apps")
logger.setLevel(logging.INFO)
tracer = trace.get_tracer("otel.demo.apps")
meter = metrics.get_meter("otel.demo.apps")
request_counter = meter.create_counter("demo.apps.requests", unit="1")
startup_counter = meter.create_counter("demo.apps.startups", unit="1")


def _flush_telemetry() -> None:
    trace.get_tracer_provider().force_flush()
    get_logger_provider().force_flush()
    metrics.get_meter_provider().force_flush()


def _emit_startup() -> None:
    attrs = {"event.name": "app.startup"}
    with tracer.start_as_current_span("demo.apps.startup") as span:
        span.set_attribute("event.name", "app.startup")
        logger.info("app startup", extra=attrs)
        startup_counter.add(1, attrs)
    _flush_telemetry()


_emit_startup()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        with tracer.start_as_current_span("demo.apps.request") as span:
            span.set_attribute("http.route", self.path)
            logger.info("app request", extra={"http.route": self.path})
            request_counter.add(1, {"http.route": self.path})
            payload = {
                "ok": True,
                "service": SERVICE_NAME,
                "tables": {
                    "spans": f"{CATALOG}.{SCHEMA}.otel_spans",
                    "logs": f"{CATALOG}.{SCHEMA}.otel_logs",
                    "metrics": f"{CATALOG}.{SCHEMA}.otel_metrics",
                },
            }
        _flush_telemetry()
        body = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    try:
        HTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
    finally:
        unconfigure_metric_export()
        unconfigure_log_export()
        unconfigure_trace_export()
