# Databricks notebook source
# ruff: noqa: E402, F821, I001

import json
import logging
import subprocess
import sys
from typing import Any

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "otel")
dbutils.widgets.text("service_name", "oteldemoserverlessgpu")
dbutils.widgets.text("otlp_endpoint", "")
dbutils.widgets.text("wheel_path", "")

catalog = dbutils.widgets.get("catalog").strip() or "main"
schema = dbutils.widgets.get("schema").strip() or "otel"
service_name = dbutils.widgets.get("service_name").strip() or "oteldemoserverlessgpu"
otlp_endpoint = dbutils.widgets.get("otlp_endpoint").strip()
wheel_path = dbutils.widgets.get("wheel_path").strip()

PIP_DEPS = [
    "opentelemetry-api>=1.20,<2.0",
    "opentelemetry-sdk>=1.20,<2.0",
    "opentelemetry-exporter-otlp-proto-http>=1.20,<2.0",
]

try:
    import pyspark_otel  # noqa: F401
except ImportError:
    if not wheel_path:
        raise
    subprocess.check_call([sys.executable, "-m", "pip", "install", "--upgrade", wheel_path, *PIP_DEPS])

from pyspark_otel.auto import instrument, uninstrument
from pyspark_otel.context import traced_spark
from pyspark_otel.tables import ensure_otel_tables

logger = logging.getLogger("otel.demo.serverless_gpu")
logger.setLevel(logging.INFO)

ensure_otel_tables(spark, catalog, schema)
instrument(
    spark,
    catalog=catalog,
    schema=schema,
    service_name=f"{service_name}driver",
    endpoint=otlp_endpoint or None,
)

summary: dict[str, Any] = {
    "driver_service": f"{service_name}driver",
    "worker_service": f"{service_name}worker",
    "catalog": catalog,
    "schema": schema,
    "tables": {
        "spans": f"{catalog}.{schema}.otel_spans",
        "logs": f"{catalog}.{schema}.otel_logs",
        "metrics": f"{catalog}.{schema}.otel_metrics",
    },
    "gpu_worker": None,
    "gpu_worker_error": None,
}

try:
    with traced_spark(spark, "demo.serverless_gpu.driver"):
        driver_rows = spark.range(1024).where("id % 7 = 0").count()
    logger.info("serverless gpu driver pulse", extra={"rows": driver_rows})

    try:
        import serverless_gpu  # noqa: F401

        summary["serverless_gpu_module"] = "available"
    except Exception as exc:
        summary["serverless_gpu_module"] = f"{type(exc).__name__}: {exc}"

    from opentelemetry import metrics, trace

    tracer = trace.get_tracer("otel.demo.serverless_gpu")
    meter = metrics.get_meter("otel.demo.serverless_gpu")
    counter = meter.create_counter("demo.serverless_gpu.requests", unit="1")
    result: dict[str, Any] = {"execution_mode": "ai_runtime_task", "cuda_available": False, "device_name": ""}

    with tracer.start_as_current_span("demo.serverless_gpu.ai_runtime") as span:
        try:
            import torch

            result["torch"] = torch.__version__
            result["cuda_available"] = bool(torch.cuda.is_available())
            if torch.cuda.is_available():
                result["device_name"] = torch.cuda.get_device_name(0)
                span.set_attribute("databricks.gpu.name", result["device_name"])
                x = torch.randn((512, 512), device="cuda")
                y = torch.mm(x, x).mean()
                result["tensor_mean"] = float(y.detach().cpu())
            else:
                result["tensor_mean"] = 0.0
        except Exception as exc:
            result["torch_error"] = f"{type(exc).__name__}: {exc}"

        logger.info("serverless gpu ai runtime pulse")
        counter.add(1)
    summary["gpu_worker"] = result
finally:
    uninstrument(spark)

print(json.dumps(summary, indent=2, sort_keys=True, default=str))
dbutils.notebook.exit(json.dumps(summary, sort_keys=True, default=str))
