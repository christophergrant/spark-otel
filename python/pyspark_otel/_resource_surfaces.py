"""Databricks surface-specific OpenTelemetry resource detectors."""

from __future__ import annotations

import os
from typing import Any

from opentelemetry.sdk.resources import Resource, ResourceDetector

from pyspark_otel._resource_common import (
    _cloud_from_app_url,
    _first_env,
    _host_from_url,
    _normalize_workspace_url,
)
from pyspark_otel.telemetry_policy import sanitize_telemetry_attributes

FieldSpec = tuple[str, tuple[str, ...], str]

_WORKSPACE_HOST_ENVS = ("DATABRICKS_WORKSPACE_HOST", "WORKSPACE_HOST", "DATABRICKS_HOST")


def _envs(prefix: str, keys: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(key if key.startswith(("DATABRICKS_", "MLFLOW_")) else f"{prefix}{key}" for key in keys)


def _field(prefix: str, attr_prefix: str, name: str, envs: tuple[str, ...], attr: str) -> FieldSpec:
    return name, _envs(prefix, envs), f"{attr_prefix}{attr}"


def _ms(name: str, envs: tuple[str, ...], attr: str) -> FieldSpec:
    return _field("DATABRICKS_MODEL_SERVING_", "databricks.model_serving.", name, envs, attr)


def _app(name: str, envs: tuple[str, ...], attr: str) -> FieldSpec:
    return _field("DATABRICKS_APP_", "databricks.app.", name, envs, attr)


_MODEL_SERVING_FIELDS: tuple[FieldSpec, ...] = (
    _ms("endpoint_id", ("ENDPOINT_ID", "DATABRICKS_ENDPOINT_ID"), "endpoint.id"),
    _ms("endpoint_name", ("ENDPOINT_NAME", "DATABRICKS_ENDPOINT_NAME"), "endpoint.name"),
    _ms("served_entity_name", ("SERVED_ENTITY_NAME", "DATABRICKS_SERVED_ENTITY_NAME"), "served_entity.name"),
    _ms("model_name", ("MODEL_NAME", "DATABRICKS_MODEL_NAME", "MLFLOW_MODEL_NAME"), "model.name"),
    _ms("model_version", ("MODEL_VERSION", "DATABRICKS_MODEL_VERSION", "MLFLOW_MODEL_VERSION"), "model.version"),
    _ms("workload_type", ("WORKLOAD_TYPE",), "workload.type"),
    _ms("workload_size", ("WORKLOAD_SIZE",), "workload.size"),
    _ms("scale_to_zero_enabled", ("SCALE_TO_ZERO_ENABLED",), "scale_to_zero.enabled"),
    _ms("min_provisioned_concurrency", ("MIN_PROVISIONED_CONCURRENCY",), "provisioned_concurrency.min"),
    _ms("max_provisioned_concurrency", ("MAX_PROVISIONED_CONCURRENCY",), "provisioned_concurrency.max"),
    _ms("route_optimized", ("ROUTE_OPTIMIZED",), "route_optimized"),
    _ms("traffic_percentage", ("TRAFFIC_PERCENTAGE",), "traffic.percentage"),
)
_APP_FIELDS: tuple[FieldSpec, ...] = (
    _app("app_name", ("NAME",), "name"),
    _app("app_url", ("URL",), "url"),
    _app("app_port", ("PORT",), "port"),
    _app("deployment_id", ("DEPLOYMENT_ID", "DEPLOYMENT"), "deployment.id"),
    _app(
        "service_principal_client_id",
        ("SERVICE_PRINCIPAL_CLIENT_ID", "DATABRICKS_CLIENT_ID"),
        "service_principal.client_id",
    ),
    _app("oauth2_app_client_id", ("OAUTH2_CLIENT_ID", "CLIENT_ID"), "oauth2.client_id"),
)


def _explicit_kwargs(values: dict[str, Any]) -> dict[str, str]:
    return {
        key: str(value) for key, value in values.items() if key not in {"self", "force", "raise_on_error"} and value
    }


def _detect_fields(explicit: dict[str, str], specs: tuple[FieldSpec, ...]) -> dict[str, str]:
    return {name: explicit.get(name, "") or _first_env(*envs) for name, envs, _attr in specs}


def _set_field_attrs(attrs: dict[str, str], values: dict[str, str], specs: tuple[FieldSpec, ...]) -> None:
    for name, _envs, attr in specs:
        if values.get(name):
            attrs[attr] = values[name]


def _add_common_attrs(attrs: dict[str, str], workspace_host: str, *, cloud_provider: str = "") -> None:
    for attr, value in (
        ("databricks.workspace.id", _first_env("DATABRICKS_WORKSPACE_ID", "DATABRICKS_ORG_ID")),
        ("databricks.workspace.url", _normalize_workspace_url(_first_env("DATABRICKS_HOST") or workspace_host)),
        ("cloud.region", _first_env("DATABRICKS_CLOUD_REGION", "AWS_REGION", "AWS_DEFAULT_REGION")),
        ("cloud.provider", _first_env("DATABRICKS_CLOUD_PROVIDER") or cloud_provider),
    ):
        if value:
            attrs[attr] = value


def _resource(attrs: dict[str, str]) -> Resource:
    return Resource(attrs) if attrs else Resource.get_empty()


class DatabricksModelServingResourceDetector(ResourceDetector):
    """Detect Databricks custom model-serving resource attributes."""

    def __init__(
        self,
        *,
        endpoint_id: str = "",
        endpoint_name: str = "",
        workspace_host: str = "",
        served_entity_name: str = "",
        model_name: str = "",
        model_version: str = "",
        workload_type: str = "",
        workload_size: str = "",
        service_name: str = "",
        scale_to_zero_enabled: str = "",
        min_provisioned_concurrency: str = "",
        max_provisioned_concurrency: str = "",
        route_optimized: str = "",
        traffic_percentage: str = "",
        force: bool = True,
        raise_on_error: bool = False,
    ) -> None:
        super().__init__(raise_on_error=raise_on_error)
        self._explicit = _explicit_kwargs(locals())
        self._force = force

    def detect(self) -> Resource:
        return _resource(self.detect_attributes())

    def detect_attributes(self) -> dict[str, str]:
        values = _detect_fields(self._explicit, _MODEL_SERVING_FIELDS)
        if not self._force and not any(
            (
                *values.values(),
                os.getenv("DATABRICKS_MODEL_SERVING", ""),
                os.getenv("DATABRICKS_PRODUCT", "") == "custom-model-serving",
            )
        ):
            return {}

        attrs = {"databricks.compute.type": "model_serving", "databricks.surface": "model_serving"}
        service_name = (
            self._explicit.get("service_name", "")
            or _first_env("OTEL_SERVICE_NAME")
            or values["endpoint_name"]
            or values["model_name"]
        )
        if service_name:
            attrs["service.name"] = service_name
        _set_field_attrs(attrs, values, _MODEL_SERVING_FIELDS)
        _add_common_attrs(
            attrs,
            _host_from_url(
                self._explicit.get("workspace_host", "")
                or _first_env("DATABRICKS_MODEL_SERVING_WORKSPACE_HOST", *_WORKSPACE_HOST_ENVS)
            ),
        )
        return sanitize_telemetry_attributes(attrs)


class DatabricksAppResourceDetector(ResourceDetector):
    """Detect Databricks Apps runtime resource attributes."""

    def __init__(
        self,
        *,
        app_name: str = "",
        app_url: str = "",
        app_port: str = "",
        deployment_id: str = "",
        service_principal_client_id: str = "",
        oauth2_app_client_id: str = "",
        workspace_host: str = "",
        service_name: str = "",
        force: bool = True,
        raise_on_error: bool = False,
    ) -> None:
        super().__init__(raise_on_error=raise_on_error)
        self._explicit = _explicit_kwargs(locals())
        self._force = force

    def detect(self) -> Resource:
        return _resource(self.detect_attributes())

    def detect_attributes(self) -> dict[str, str]:
        values = _detect_fields(self._explicit, _APP_FIELDS)
        app_marker = any(values[name] for name in ("app_name", "app_url", "app_port", "deployment_id"))
        if not self._force and not any(
            (app_marker, os.getenv("DATABRICKS_APP", ""), os.getenv("DATABRICKS_PRODUCT", "") == "apps")
        ):
            return {}

        attrs = {"databricks.compute.type": "app", "databricks.surface": "apps"}
        service_name = self._explicit.get("service_name", "") or _first_env("OTEL_SERVICE_NAME") or values["app_name"]
        if service_name:
            attrs["service.name"] = service_name
        _set_field_attrs(attrs, values, _APP_FIELDS)
        _add_common_attrs(
            attrs,
            _host_from_url(
                self._explicit.get("workspace_host", "")
                or _first_env("DATABRICKS_APP_WORKSPACE_HOST", *_WORKSPACE_HOST_ENVS)
            ),
            cloud_provider=_cloud_from_app_url(values["app_url"]),
        )
        return sanitize_telemetry_attributes(attrs)
