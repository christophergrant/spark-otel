"""Build OTLP exporters from resolved signal export plans."""

from __future__ import annotations

import importlib
from collections.abc import Callable
from typing import Any

from pyspark_otel._export_plan import SignalExportPlan
from pyspark_otel._otlp_exporter import (
    grpc_compression_value,
    grpc_credentials_for_transport,
    http_compression_value,
)


def build_otlp_exporter_from_plan(
    plan: SignalExportPlan,
    *,
    allow_sdk_default_endpoint: bool = False,
    module_importer: Callable[[str], Any] = importlib.import_module,
    exporter_builder: Callable[..., tuple[Any, str]],
):
    """Build an OTLP exporter from a resolved signal export plan."""
    if plan.endpoint:
        return exporter_builder(
            plan.signal,
            plan.endpoint,
            plan.protocol,
            plan.headers,
            timeout=plan.timeout,
            transport=plan.transport,
            endpoint_is_signal_specific=plan.endpoint_is_signal_specific,
        )
    if not allow_sdk_default_endpoint:
        raise ValueError("SignalExportPlan.endpoint is required")

    from pyspark_otel._otlp_exporter import otlp_exporter_class
    from pyspark_otel.config import ensure_transport_config

    normalized_protocol = "grpc" if str(plan.protocol or "").strip().lower() == "grpc" else "http/protobuf"
    transport = ensure_transport_config(plan.transport)
    exporter_class = otlp_exporter_class(
        normalized_protocol,
        plan.signal,
        module_importer=module_importer,
    )

    kwargs: dict[str, Any] = {"headers": dict(plan.headers)}
    if plan.timeout is not None:
        kwargs["timeout"] = plan.timeout

    if normalized_protocol == "grpc":
        compression = grpc_compression_value(transport.compression)
        if compression is not None:
            kwargs["compression"] = compression
        credentials = grpc_credentials_for_transport(transport, insecure=None)
        if credentials is not None:
            kwargs["credentials"] = credentials
    else:
        compression = http_compression_value(transport.compression)
        if compression is not None:
            kwargs["compression"] = compression
        if transport.certificate_file:
            kwargs["certificate_file"] = transport.certificate_file
        if transport.client_key_file:
            kwargs["client_key_file"] = transport.client_key_file
        if transport.client_certificate_file:
            kwargs["client_certificate_file"] = transport.client_certificate_file

    return exporter_class(**kwargs), ""
