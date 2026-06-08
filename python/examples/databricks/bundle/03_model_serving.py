# Databricks notebook source
# ruff: noqa: F821, ANN001

from __future__ import annotations

import importlib
import json
import os
import textwrap
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

import mlflow
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import serving as serving_types
from databricks.sdk.service.serving import Route, ServedEntityInput, TrafficConfig
from mlflow.models import ModelSignature
from mlflow.types.schema import ColSpec, Schema

from pyspark_otel.model_serving import (
    MODEL_SERVING_BAGGAGE_FIELD,
    MODEL_SERVING_TRACEPARENT_FIELD,
    MODEL_SERVING_TRACESTATE_FIELD,
    inject_model_serving_trace_context,
    model_serving_endpoint_telemetry_config,
)
from pyspark_otel.trace_export import configure_trace_export, unconfigure_trace_export

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "otel")
dbutils.widgets.text("service_name", "oteldemomodelserving")
dbutils.widgets.text("registered_model_name", "main.otel.otel_python_demo_model")
dbutils.widgets.text("endpoint_name", "otel-python-demo-model-serving")
dbutils.widgets.text("wheel_path", "")

catalog = dbutils.widgets.get("catalog").strip() or "main"
schema = dbutils.widgets.get("schema").strip() or "otel"
service_name = dbutils.widgets.get("service_name").strip() or "oteldemomodelserving"
registered_model_name = dbutils.widgets.get("registered_model_name").strip()
endpoint_name = dbutils.widgets.get("endpoint_name").strip()
wheel_path = dbutils.widgets.get("wheel_path").strip()

served_entity_name = "oteldemomodel"
summary: dict[str, Any] = {
    "catalog": catalog,
    "schema": schema,
    "service_name": service_name,
    "registered_model_name": registered_model_name,
    "endpoint_name": endpoint_name,
    "status": "starting",
}


def _print_and_exit(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True))
    dbutils.notebook.exit(json.dumps(payload, sort_keys=True))


def _latest_registered_version(name: str) -> str:
    client = mlflow.MlflowClient()
    versions = client.search_model_versions(f"name = '{name}'")
    if not versions:
        raise RuntimeError(f"No registered versions found for {name}")
    latest = max(versions, key=lambda version: int(getattr(version, "creation_timestamp", 0) or 0))
    return str(latest.version)


def _wait_for_registered_version(name: str, version: str) -> str:
    client = mlflow.MlflowClient()
    deadline = time.time() + 600
    last_status = ""
    while time.time() < deadline:
        model_version = client.get_model_version(name, version)
        last_status = str(getattr(model_version, "status", "") or "")
        if last_status == "READY":
            return last_status
        if last_status == "FAILED_REGISTRATION":
            raise RuntimeError(f"Model registration failed for {name} version {version}")
        time.sleep(10)
    raise TimeoutError(f"Timed out waiting for {name} version {version}; last status: {last_status}")


def _endpoint_exists(workspace: WorkspaceClient, name: str) -> bool:
    try:
        workspace.serving_endpoints.get(name)
        return True
    except Exception as exc:
        message = str(exc)
        if "RESOURCE_DOES_NOT_EXIST" in message or "NOT_FOUND" in message or "does not exist" in message.lower():
            return False
        raise


def _enum_value(value) -> str:
    return str(getattr(value, "value", value) or "")


def _endpoint_update_failed(endpoint) -> bool:
    state = getattr(endpoint, "state", None)
    return _enum_value(getattr(state, "config_update", "")).upper() == "UPDATE_FAILED"


def _delete_endpoint_and_wait(workspace: WorkspaceClient, name: str) -> None:
    workspace.serving_endpoints.delete(name)
    deadline = time.time() + 600
    while time.time() < deadline:
        if not _endpoint_exists(workspace, name):
            return
        time.sleep(10)
    raise TimeoutError(f"Timed out waiting for failed endpoint {name} to delete")


def _cpu_workload_type():
    workload_type = getattr(serving_types, "ServingModelWorkloadType", None)
    return getattr(workload_type, "CPU", "CPU") if workload_type is not None else "CPU"


def _model_signature() -> ModelSignature:
    return ModelSignature(
        inputs=Schema(
            [
                ColSpec("double", "value"),
                ColSpec("string", MODEL_SERVING_TRACEPARENT_FIELD, required=False),
                ColSpec("string", MODEL_SERVING_TRACESTATE_FIELD, required=False),
                ColSpec("string", MODEL_SERVING_BAGGAGE_FIELD, required=False),
            ]
        ),
        outputs=Schema([ColSpec("double", "value")]),
    )


def _log_and_register_model() -> str:
    mlflow.set_registry_uri("databricks-uc")
    requirements = [
        f"mlflow=={mlflow.__version__}",
        "databricks-sdk>=0.20",
        "opentelemetry-api>=1.20,<2.0",
        "opentelemetry-sdk>=1.20,<2.0",
        "opentelemetry-exporter-otlp-proto-http>=1.20,<2.0",
        "pandas>=2.0",
    ]
    model_code = _write_code_model()
    code_paths = _model_code_paths(requirements)

    with mlflow.start_run(run_name="oteldemomodelserving"):
        model_info = mlflow.pyfunc.log_model(
            artifact_path="model",
            python_model=str(model_code),
            code_paths=code_paths,
            registered_model_name=registered_model_name,
            pip_requirements=requirements,
            signature=_model_signature(),
        )

    version = str(getattr(model_info, "registered_model_version", "") or "")
    return version or _latest_registered_version(registered_model_name)


def _model_code_paths(requirements: list[str]) -> list[str]:
    if wheel_path:
        wheel = Path(wheel_path)
        if not wheel.exists():
            raise FileNotFoundError(f"pyspark-otel wheel not found at {wheel_path}")
        requirements.append(f"code/{wheel.name}")
        return [str(wheel)]

    package_root = Path(importlib.import_module("pyspark_otel").__file__).resolve().parent
    return [str(package_root)]


def _create_or_update_endpoint(version: str) -> str:
    workspace = WorkspaceClient()
    served_entity = ServedEntityInput(
        name=served_entity_name,
        entity_name=registered_model_name,
        entity_version=version,
        workload_size="Small",
        workload_type=_cpu_workload_type(),
        scale_to_zero_enabled=True,
        environment_vars={
            "OTEL_SERVICE_NAME": service_name,
            "OTEL_REGISTERED_MODEL_NAME": registered_model_name,
            "OTEL_SERVED_ENTITY_NAME": served_entity_name,
            "PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
        },
    )
    try:
        route = Route(served_entity_name=served_entity_name, traffic_percentage=100)
    except TypeError:
        route = Route(served_model_name=served_entity_name, traffic_percentage=100)
    traffic = TrafficConfig(routes=[route])

    if _endpoint_exists(workspace, endpoint_name):
        endpoint = workspace.serving_endpoints.get(endpoint_name)
        if _endpoint_update_failed(endpoint):
            _delete_endpoint_and_wait(workspace, endpoint_name)
        else:
            workspace.serving_endpoints.update_config_and_wait(
                endpoint_name,
                served_entities=[served_entity],
                traffic_config=traffic,
                timeout=timedelta(minutes=30),
            )
            return "updated"

    if _endpoint_exists(workspace, endpoint_name):
        workspace.serving_endpoints.update_config_and_wait(
            endpoint_name,
            served_entities=[served_entity],
            traffic_config=traffic,
            timeout=timedelta(minutes=30),
        )
        return "updated"

    telemetry_config = model_serving_endpoint_telemetry_config(catalog, schema)["telemetry_config"]
    workspace.api_client.do(
        "POST",
        "/api/2.0/serving-endpoints",
        body={
            "name": endpoint_name,
            "config": {
                "served_entities": [_served_entity_payload(version)],
                "traffic_config": {
                    "routes": [
                        {
                            "served_entity_name": served_entity_name,
                            "traffic_percentage": 100,
                        }
                    ]
                },
            },
            "telemetry_config": telemetry_config,
        },
    )
    _wait_for_endpoint_ready(workspace, endpoint_name)
    return "created"


def _served_entity_payload(version: str) -> dict[str, Any]:
    return {
        "name": served_entity_name,
        "entity_name": registered_model_name,
        "entity_version": version,
        "workload_size": "Small",
        "workload_type": _enum_value(_cpu_workload_type()) or "CPU",
        "scale_to_zero_enabled": True,
        "environment_vars": {
            "OTEL_SERVICE_NAME": service_name,
            "OTEL_REGISTERED_MODEL_NAME": registered_model_name,
            "OTEL_SERVED_ENTITY_NAME": served_entity_name,
            "PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
        },
    }


def _wait_for_endpoint_ready(workspace: WorkspaceClient, name: str) -> None:
    deadline = time.time() + 1800
    last_state = ""
    while time.time() < deadline:
        endpoint = workspace.serving_endpoints.get(name)
        state = getattr(endpoint, "state", None)
        ready = _enum_value(getattr(state, "ready", ""))
        config_update = _enum_value(getattr(state, "config_update", ""))
        last_state = f"ready={ready}, config_update={config_update}"
        if ready.upper() == "READY" and config_update.upper() not in {"IN_PROGRESS", "UPDATE_FAILED"}:
            return
        if config_update.upper() == "UPDATE_FAILED":
            raise RuntimeError(f"Endpoint {name} update failed")
        time.sleep(10)
    raise TimeoutError(f"Timed out waiting for endpoint {name}; last state: {last_state}")


def _query_endpoint_with_trace():
    from opentelemetry import trace
    from opentelemetry.trace import SpanKind

    configure_trace_export(
        spark,
        catalog=catalog,
        schema=schema,
        service_name=f"{service_name}-client",
    )
    try:
        tracer = trace.get_tracer("otel.demo.model_serving.client")
        with tracer.start_as_current_span("demo.model_serving.invoke", kind=SpanKind.CLIENT) as span:
            span.set_attribute("databricks.model_serving.endpoint.name", endpoint_name)
            response = WorkspaceClient().serving_endpoints.query(
                endpoint_name,
                dataframe_records=inject_model_serving_trace_context(
                    [{"value": 1.0}, {"value": 2.0}],
                ),
            )
            return response.as_dict() if hasattr(response, "as_dict") else str(response)
    finally:
        unconfigure_trace_export()


def _write_code_model() -> Path:
    model_code = f"""
from __future__ import annotations

import logging
import os

import mlflow
import pandas as pd


SERVICE_NAME = os.getenv("OTEL_SERVICE_NAME", {service_name!r})
REGISTERED_MODEL_NAME = os.getenv("OTEL_REGISTERED_MODEL_NAME", {registered_model_name!r})
SERVED_ENTITY_NAME = os.getenv("OTEL_SERVED_ENTITY_NAME", {served_entity_name!r})


class DemoModel(mlflow.pyfunc.PythonModel):
    def load_context(self, context) -> None:
        from pyspark_otel.model_serving import instrument_model_serving, traced_model_serving_predict

        self._traced_model_serving_predict = traced_model_serving_predict
        self._otel = instrument_model_serving(
            service_name=SERVICE_NAME,
            model_name=REGISTERED_MODEL_NAME,
            served_entity_name=SERVED_ENTITY_NAME,
            workload_type="CPU",
            workload_size="Small",
        )
        self._meter = self._otel.meter("otel.demo.model_serving")
        self._counter = self._meter.create_counter("demo.model_serving.predictions", unit="1")
        self._logger = logging.getLogger("otel.demo.model_serving")
        self._logger.setLevel(logging.INFO)

    def predict(self, context, model_input: pd.DataFrame) -> pd.DataFrame:
        row_count = len(model_input)
        with self._traced_model_serving_predict(
            self._otel,
            model_input,
            span_name="demo.model_serving.predict",
            tracer_name="otel.demo.model_serving",
            attributes={{"model.input.rows": row_count}},
        ) as (features, span):
            span.set_attribute("model.input.rows", row_count)
            self._otel.log(
                "model serving prediction received",
                attributes={{"model.input.rows": row_count}},
                event_name="model.predict",
            )
            self._counter.add(row_count)
            self._logger.info("model serving prediction finished")
        return features


mlflow.models.set_model(DemoModel())
"""
    model_path = Path(f"/tmp/otel_demo_model_serving_{os.getpid()}_{int(time.time())}.py")
    model_path.write_text(textwrap.dedent(model_code).strip() + "\n", encoding="utf-8")
    return model_path


version = _log_and_register_model()
summary["model_version"] = version
summary["model_version_status"] = _wait_for_registered_version(registered_model_name, version)
summary["endpoint_action"] = _create_or_update_endpoint(version)
summary["query_response"] = _query_endpoint_with_trace()
summary["status"] = "ok"

_print_and_exit(summary)
