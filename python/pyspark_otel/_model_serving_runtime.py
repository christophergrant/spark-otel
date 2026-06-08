"""Runtime/config resolution for Databricks model-serving instrumentation."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Any

from pyspark_otel._export_plan import RuntimeExportPlan, SignalExportPlan, SignalName, runtime_export_plan
from pyspark_otel.config import OtelConfig, OtlpTransportConfig, parse_otlp_headers


@dataclass(frozen=True)
class ModelServingRuntime:
    resource: Any
    config: OtelConfig | None
    endpoint: str
    protocol: str
    headers: dict[str, str]
    transport: OtlpTransportConfig | None
    timeout: float | None
    export_plan: RuntimeExportPlan

    def signal_plan(self, signal: SignalName) -> SignalExportPlan:
        return self.export_plan.primary(signal)


def resolve_model_serving_config(
    *,
    destination: str | None,
    traces_table: str | None,
    logs_table: str | None,
    metrics_table: str | None,
    endpoint: str,
    service_name: str,
    create_tables: bool,
    raise_on_error: bool,
    transport: OtlpTransportConfig | None,
    config: OtelConfig | None,
) -> OtelConfig | None:
    if not any((config is not None, destination, traces_table, logs_table, metrics_table)):
        return None

    from pyspark_otel.runtime_config import resolve_config

    resolved = resolve_config(
        None,
        destination=destination,
        traces_table=traces_table,
        logs_table=logs_table,
        metrics_table=metrics_table,
        endpoint=endpoint or None,
        service_name=service_name or None,
        transport=transport,
        config=config,
        create_tables=create_tables,
        raise_on_error=raise_on_error,
    )
    if resolved.service_name == "spark" and not service_name and not (config is not None and config.service_name):
        resolved = replace(resolved, service_name="")
    return resolved


def resolve_model_serving_runtime(
    *,
    config: OtelConfig | None,
    service_name: str,
    endpoint_id: str,
    endpoint_name: str,
    workspace_host: str,
    served_entity_name: str,
    model_name: str,
    model_version: str,
    workload_type: str,
    workload_size: str,
    resource_attributes: Mapping[str, Any] | None,
    endpoint: str,
    protocol: str,
    headers: Mapping[str, str] | None,
    timeout: float | None,
    transport: OtlpTransportConfig | None,
) -> ModelServingRuntime:
    from opentelemetry.sdk.resources import Resource

    from pyspark_otel.telemetry_schema import TELEMETRY_SCHEMA_URL

    resource_attrs = model_serving_resource_attrs(
        service_name=service_name,
        endpoint_id=endpoint_id,
        endpoint_name=endpoint_name,
        workspace_host=workspace_host,
        served_entity_name=served_entity_name,
        model_name=model_name,
        model_version=model_version,
        workload_type=workload_type,
        workload_size=workload_size,
        resource_attributes=resource_attributes,
        config=config,
    )
    try:
        resource = Resource.create(resource_attrs, schema_url=TELEMETRY_SCHEMA_URL)
    except TypeError:
        resource = Resource.create(resource_attrs)

    resolved_endpoint = resolved_endpoint_for_model_serving(endpoint, config)
    if has_table_routing(config) and not resolved_endpoint:
        raise ValueError(
            "No OTLP endpoint configured for model-serving UC table export. "
            "Pass endpoint=, set DATABRICKS_HOST, or configure PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT."
        )
    resolved_headers = resolved_headers_for_model_serving(headers, config)
    if resolved_endpoint:
        from pyspark_otel._export_common import resolve_auth_headers

        resolved_headers.update(resolve_auth_headers(None, config, resolved_endpoint))
    export_plan = runtime_export_plan(
        config,
        endpoint=resolved_endpoint,
        protocol=resolved_protocol_for_model_serving(protocol, config),
        headers=resolved_headers,
        transport=transport or (config.transport if config is not None else None),
        timeout=timeout,
    )
    return ModelServingRuntime(
        resource=resource,
        config=config,
        endpoint=resolved_endpoint,
        protocol=export_plan.protocol,
        headers=resolved_headers,
        transport=export_plan.transport,
        timeout=timeout,
        export_plan=export_plan,
    )


def has_table_routing(config: OtelConfig | None) -> bool:
    if config is None:
        return False
    return any(config.tables.as_dict().values())


def model_serving_resource_attrs(
    *,
    service_name: str,
    endpoint_id: str,
    endpoint_name: str,
    workspace_host: str,
    served_entity_name: str,
    model_name: str,
    model_version: str,
    workload_type: str,
    workload_size: str,
    resource_attributes: Mapping[str, Any] | None,
    config: OtelConfig | None,
) -> dict[str, Any]:
    from pyspark_otel._zerobus import zerobus_resource_attributes
    from pyspark_otel.resource import DatabricksModelServingResourceDetector, DatabricksResourceDetector

    attrs: dict[str, Any] = {}
    attrs.update(DatabricksResourceDetector(None).detect_attributes())
    attrs.update(
        DatabricksModelServingResourceDetector(
            endpoint_id=endpoint_id,
            endpoint_name=endpoint_name,
            workspace_host=workspace_host,
            served_entity_name=served_entity_name,
            model_name=model_name,
            model_version=model_version,
            workload_type=workload_type,
            workload_size=workload_size,
            service_name=service_name or (config.service_name if config is not None else ""),
            force=True,
        ).detect_attributes()
    )
    attrs.update(zerobus_resource_attributes())
    if resource_attributes:
        attrs.update(dict(resource_attributes))

    resolved_service_name = (
        service_name
        or (config.service_name if config is not None else "")
        or os.getenv("OTEL_SERVICE_NAME", "")
        or str(attrs.get("service.name", "") or "")
        or str(attrs.get("databricks.model_serving.endpoint.name", "") or "")
        or str(attrs.get("databricks.model_serving.model.name", "") or "")
        or "databricks-model-serving"
    )
    attrs["service.name"] = resolved_service_name
    return {key: value for key, value in attrs.items() if value not in ("", None)}


def resolved_endpoint_for_model_serving(endpoint: str, config: OtelConfig | None) -> str:
    if endpoint:
        return endpoint
    if config is not None and config.endpoint:
        return config.endpoint
    return os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT", "") or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")


def resolved_protocol_for_model_serving(protocol: str, config: OtelConfig | None) -> str:
    clean = str(protocol or "").strip()
    if clean:
        return clean
    if config is not None and config.protocol:
        return config.protocol
    return (
        os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL")
        or os.getenv("OTEL_EXPORTER_OTLP_PROTOCOL")
        or "http/protobuf"
    )


def resolved_headers_for_model_serving(headers: Mapping[str, str] | None, config: OtelConfig | None) -> dict[str, str]:
    resolved: dict[str, str] = {}
    resolved.update(parse_otlp_headers(os.getenv("OTEL_EXPORTER_OTLP_HEADERS", "")))
    resolved.update(parse_otlp_headers(os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_HEADERS", "")))
    if config is not None:
        resolved.update(dict(config.headers))
    if headers:
        resolved.update(dict(headers))
    return resolved
