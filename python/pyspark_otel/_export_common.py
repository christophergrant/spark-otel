"""Shared helpers for ``configure_*_export`` entry points.

Extracted from ``log_export.py`` so that ``trace_export.py`` and
``metric_export.py`` can reuse endpoint resolution, header resolution,
auth resolution, and resource building without duplication.
"""

from __future__ import annotations

import importlib
import logging
import os
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from pyspark_otel._export_auth import (
    AuthHeaderProvider,
    acquire_oauth_token_with_expiry,
    detect_runtime_bearer_token,
    detect_runtime_workspace_host,
    sdk_auth_headers,
)
from pyspark_otel._export_headers import (
    resolve_auth_headers as _resolve_auth_headers,
)
from pyspark_otel._export_headers import (
    resolve_headers_and_service as _resolve_headers_and_service,
)
from pyspark_otel._export_plan import SignalExportPlan, SignalName, runtime_export_plan
from pyspark_otel._export_plan_build import (
    build_otlp_exporter_from_plan as _build_otlp_exporter_from_plan,
)
from pyspark_otel._lifecycle import LifecycleTransaction
from pyspark_otel._otlp_exporter import (
    build_otlp_exporter as _build_otlp_exporter,
)
from pyspark_otel._otlp_exporter import (
    grpc_channel_for_endpoint,
    grpc_endpoint_config,
    http_transport_request_kwargs,
)
from pyspark_otel._provider_bind import (
    bind_global_logger_provider,
    bind_global_meter_provider,
    bind_global_tracer_provider,
    unbind_global_logger_provider,
    unbind_global_meter_provider,
    unbind_global_tracer_provider,
)

if TYPE_CHECKING:
    from pyspark_otel.config import OtelConfig, OtlpTransportConfig

__all__ = (
    "bind_global_logger_provider",
    "bind_global_meter_provider",
    "bind_global_tracer_provider",
    "grpc_channel_for_endpoint",
    "grpc_endpoint_config",
    "http_transport_request_kwargs",
    "unbind_global_logger_provider",
    "unbind_global_meter_provider",
    "unbind_global_tracer_provider",
)

logger = logging.getLogger("pyspark.otel.export_common")

_NO_ENDPOINT_MSG = (
    "No OTLP endpoint configured. Pass destination=, "
    "set spark.otel.exporter.otlp.endpoint, pass endpoint=, "
    "or provide an OtelConfig with an endpoint."
)

_SIGNAL_TABLE_KWARGS: dict[SignalName, str] = {
    "traces": "traces_table",
    "metrics": "metrics_table",
    "logs": "logs_table",
}
_DEFAULT_SIGNAL_TABLES: dict[SignalName, str] = {
    "traces": "otel_spans",
    "metrics": "otel_metrics",
    "logs": "otel_logs",
}

_OTLP_ENDPOINT_ENV_KEYS = (
    "PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "PYSPARK_OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "PYSPARK_OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "PYSPARK_OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
    "PYSPARK_OTEL_EXPORTER_OTLP_FANOUT_ENDPOINT",
    "OTEL_EXPORTER_OTLP_FANOUT_ENDPOINT",
)
_OTLP_ROUTING_CONF_KEYS = (
    "spark.otel.databricks.destination",
    "spark.otel.exporter.otlp.endpoint",
    "spark.otel.exporter.otlp.traces.endpoint",
    "spark.otel.exporter.otlp.metrics.endpoint",
    "spark.otel.exporter.otlp.logs.endpoint",
    "spark.otel.exporter.otlp.fanout.endpoint",
)


def _destination_parts(destination: str) -> tuple[str, ...]:
    clean = str(destination or "").strip()
    if not clean:
        return ()
    parts = tuple(part.strip() for part in clean.split("."))
    if any(not part for part in parts) or len(parts) not in {2, 3}:
        raise ValueError("destination must be catalog.schema")
    return parts


def _resolve_standalone_routing(
    *,
    signal: SignalName,
    destination: str,
    table: str,
) -> tuple[str, str, str]:
    parts = _destination_parts(destination)
    if not parts:
        return "", "", table
    if len(parts) == 2:
        return parts[0], parts[1], table
    table_kwarg = _SIGNAL_TABLE_KWARGS[signal]
    raise ValueError(f"destination must be catalog.schema; pass {table_kwarg}= for a full table path")


def _conf_value(spark_session, key: str) -> str:
    if spark_session is None:
        return ""
    try:
        return str(spark_session.conf.get(key, "") or "").strip()
    except TypeError:
        try:
            return str(spark_session.conf.get(key) or "").strip()
        except Exception:
            return ""
    except Exception:
        return ""


def _config_has_otlp_routing(config: OtelConfig | None) -> bool:
    if config is None:
        return False
    tables = config.tables.as_dict()
    return bool(
        str(config.endpoint or "").strip()
        or str(config.profile or "").strip()
        or any(str(value or "").strip() for value in tables.values())
        or config.extra_exporters
    )


def _has_explicit_standalone_otlp_routing(
    spark_session,
    config: OtelConfig | None,
    *,
    destination: str,
    endpoint: str,
    profile: str,
) -> bool:
    if str(destination or "").strip() or str(endpoint or "").strip() or str(profile or "").strip():
        return True
    if _config_has_otlp_routing(config):
        return True
    if os.getenv("PYSPARK_OTEL_DATABRICKS_DESTINATION"):
        return True
    if any(os.getenv(key) for key in _OTLP_ENDPOINT_ENV_KEYS):
        return True
    return any(_conf_value(spark_session, key) for key in _OTLP_ROUTING_CONF_KEYS)


@dataclass(frozen=True)
class StandaloneExportSetup:
    config: OtelConfig
    endpoint: str
    protocol: str
    headers: dict[str, str]
    transport: OtlpTransportConfig
    timeout: float | None
    service_name: str
    resource: Any
    endpoint_is_signal_specific: bool = False


def shutdown_provider(provider) -> None:
    """Flush and shut down an OTel provider, swallowing errors."""
    if provider is None:
        return
    try:
        provider.force_flush(timeout_millis=5000)
        provider.shutdown()
    except Exception:
        logger.debug("Failed to flush or shut down OpenTelemetry provider", exc_info=True)


def shutdown_exporter(exporter) -> None:
    """Flush and shut down an OTel exporter, swallowing errors."""
    if exporter is None:
        return
    try:
        force_flush = getattr(exporter, "force_flush", None)
        if callable(force_flush):
            force_flush(timeout_millis=5000)
    except Exception:
        logger.debug("Failed to flush OpenTelemetry exporter", exc_info=True)
    try:
        shutdown = getattr(exporter, "shutdown", None)
        if callable(shutdown):
            shutdown()
    except Exception:
        logger.debug("Failed to shut down OpenTelemetry exporter", exc_info=True)


def _cleanup_bound_provider(provider, unbind_provider: Callable[[Any], None]) -> None:
    unbind_provider(provider)
    shutdown_provider(provider)


def remove_logging_handler(handler) -> None:
    """Remove *handler* from all Python loggers it's attached to."""
    if handler is None:
        return
    for name in list(logging.Logger.manager.loggerDict) + [None]:
        try:
            lg = logging.getLogger(name)
            if handler in lg.handlers:
                lg.removeHandler(handler)
        except Exception:
            logger.debug("Failed to remove logging handler from logger %r", name, exc_info=True)


def resolve_entrypoint_config(
    spark_session,
    config: OtelConfig | None,
    *,
    signal: SignalName,
    table: str,
    endpoint: str,
    service_name: str,
    create_tables: bool,
    destination: str = "",
    profile: str = "",
) -> OtelConfig:
    """Materialize config for a standalone ``configure_*_export`` entrypoint."""
    resolved_catalog, resolved_schema, resolved_table = _resolve_standalone_routing(
        signal=signal,
        destination=destination,
        table=table,
    )
    if config is not None:
        from pyspark_otel.config import (
            conf_get,
        )
        from pyspark_otel.runtime_config import (
            resolve_config,
            resolve_runtime_otlp_headers,
        )

        table_kwargs: dict[str, str | None] = {
            "traces_table": None,
            "logs_table": None,
            "metrics_table": None,
        }
        table_kwargs[_SIGNAL_TABLE_KWARGS[signal]] = resolved_table
        resolved = resolve_config(
            spark_session,
            config=config,
            destination=destination or None,
            profile=profile or None,
            traces_table=table_kwargs["traces_table"],
            logs_table=table_kwargs["logs_table"],
            metrics_table=table_kwargs["metrics_table"],
            create_tables=create_tables,
        )
        resolved_headers = resolve_runtime_otlp_headers(
            spark_session=spark_session,
            conf_getter=conf_get,
            explicit_headers=resolved.headers,
        )
        return replace(
            resolved,
            headers=resolved_headers,
        )

    from pyspark_otel.runtime_config import resolve_config

    table_kwargs: dict[str, str | None] = {
        "traces_table": None,
        "logs_table": None,
        "metrics_table": None,
    }
    table_kwargs[_SIGNAL_TABLE_KWARGS[signal]] = resolved_table
    return resolve_config(
        spark_session,
        destination=destination or None,
        traces_table=table_kwargs["traces_table"],
        logs_table=table_kwargs["logs_table"],
        metrics_table=table_kwargs["metrics_table"],
        endpoint=endpoint or None,
        profile=profile or None,
        service_name=service_name or None,
        create_tables=create_tables,
    )


def resolve_standalone_export_setup(
    spark_session,
    config: OtelConfig,
    *,
    signal: SignalName,
    service_name: str,
    resource: Any = None,
) -> StandaloneExportSetup:
    """Resolve common config state for a standalone export entrypoint."""
    from pyspark_otel.config import conf_get
    from pyspark_otel.runtime_config import (
        resolve_runtime_otlp_signal_endpoint,
        resolve_runtime_otlp_signal_headers,
        resolve_runtime_otlp_signal_protocol,
        resolve_runtime_otlp_signal_transport,
    )

    signal_specific_endpoint = resolve_runtime_otlp_signal_endpoint(
        signal,
        spark_session=spark_session,
        conf_getter=conf_get,
    )
    resolved_endpoint = signal_specific_endpoint or config.endpoint
    if not resolved_endpoint:
        raise ValueError(_NO_ENDPOINT_MSG)

    protocol = (
        str(
            resolve_runtime_otlp_signal_protocol(
                signal,
                spark_session=spark_session,
                conf_getter=conf_get,
            )
            or config.protocol
            or ""
        )
        .strip()
        .lower()
        or "http/protobuf"
    )
    headers, resolved_service = resolve_headers_and_service(
        spark_session,
        config,
        resolved_endpoint,
        service_name,
        signal=signal,
    )
    headers.update(
        resolve_runtime_otlp_signal_headers(
            signal,
            spark_session=spark_session,
            conf_getter=conf_get,
        )
    )
    transport = resolve_runtime_otlp_signal_transport(
        signal,
        config.transport,
        spark_session=spark_session,
        conf_getter=conf_get,
    )
    setup_config = replace(
        config,
        endpoint=resolved_endpoint,
        protocol=protocol,
        headers=dict(headers),
        transport=transport,
    )
    headers.update(resolve_auth_headers(spark_session, setup_config, resolved_endpoint))
    from pyspark_otel._zerobus import with_zerobus_attribution_headers

    headers = with_zerobus_attribution_headers(headers)
    if resource is None:
        from pyspark_otel._resource_build import build_resource

        resource = build_resource(spark_session, resolved_service)

    return StandaloneExportSetup(
        config=setup_config,
        endpoint=resolved_endpoint,
        protocol=protocol,
        headers=headers,
        transport=transport,
        timeout=transport.timeout,
        service_name=resolved_service,
        resource=resource,
        endpoint_is_signal_specific=bool(signal_specific_endpoint),
    )


def configure_standalone_export(
    spark_session,
    *,
    signal: SignalName,
    config: OtelConfig | None,
    table: str,
    endpoint: str,
    service_name: str,
    create_tables: bool,
    validation_probe: bool,
    raise_on_error: bool,
    provider_factory: Callable[..., Any],
    bind_provider: Callable[[Any], bool],
    unbind_provider: Callable[[Any], None],
    handle_name: str,
    destination: str = "",
    profile: str = "",
    close_callback: Callable[[], None] | None = None,
    on_bound: Callable[[Any, StandaloneExportSetup, str], Callable[[], None] | None] | None = None,
    resource: Any = None,
    console: bool = False,
):
    """Shared implementation for standalone Python export entrypoints."""
    configure_otlp = True
    if console:
        configure_otlp = _has_explicit_standalone_otlp_routing(
            spark_session,
            config,
            destination=destination,
            endpoint=endpoint,
            profile=profile,
        )
    resolved_config = resolve_entrypoint_config(
        spark_session,
        config,
        signal=signal,
        destination=destination,
        table=table,
        endpoint=endpoint,
        profile=profile,
        service_name=service_name,
        create_tables=create_tables,
    )
    if configure_otlp:
        setup = resolve_standalone_export_setup(
            spark_session,
            resolved_config,
            signal=signal,
            service_name=service_name,
            resource=resource,
        )
    else:
        from pyspark_otel._resource_build import build_resource
        from pyspark_otel.config import DatabricksTables

        service = str(service_name or resolved_config.service_name or "spark").strip() or "spark"
        setup_config = replace(
            resolved_config,
            endpoint="",
            tables=DatabricksTables(),
        )
        setup = StandaloneExportSetup(
            config=setup_config,
            endpoint="",
            protocol="",
            headers={},
            transport=setup_config.transport,
            timeout=None,
            service_name=service,
            resource=resource if resource is not None else build_resource(spark_session, service),
            endpoint_is_signal_specific=False,
        )

    exporter = None
    provider = None
    rollback = LifecycleTransaction(logger=logger, context=f"{handle_name} rollback")

    try:
        plan = None
        resolved_signal_endpoint = "console"
        if configure_otlp:
            export_plan = runtime_export_plan(
                setup.config,
                endpoint=setup.endpoint,
                protocol=setup.protocol,
                headers=setup.headers,
                transport=setup.transport,
                timeout=setup.timeout,
                endpoint_is_signal_specific=setup.endpoint_is_signal_specific,
            )
            plan = export_plan.primary(signal)
            exporter, resolved_signal_endpoint = build_otlp_exporter_from_plan(plan)
        provider = provider_factory(setup, exporter, plan)
        rollback.add(lambda provider=provider: _cleanup_bound_provider(provider, unbind_provider))
        if not bind_provider(provider):
            provider_label = {
                "logs": "LoggerProvider",
                "metrics": "MeterProvider",
                "traces": "TracerProvider",
            }[signal]
            logger.warning(
                "Global %s already set outside pyspark_otel; direct OpenTelemetry %s will keep using "
                "the existing provider.",
                provider_label,
                signal,
            )
        if on_bound is not None:
            cleanup = on_bound(provider, setup, resolved_signal_endpoint)
            rollback.add(cleanup)

        from pyspark_otel.config import OtelHandle

        handle = OtelHandle(
            spark_session,
            setup.config,
            name=handle_name,
            close_callback=close_callback,
        )
        if validation_probe and configure_otlp:
            handle._auto_validate(raise_on_error=bool(raise_on_error))
        rollback.commit()
        return handle, provider
    except Exception:
        if provider is not None:
            rollback.rollback()
        elif exporter is not None:
            shutdown_exporter(exporter)
        raise


def build_otlp_exporter(
    signal: SignalName,
    endpoint: str,
    protocol: str,
    headers: dict[str, str],
    *,
    timeout: float | None = None,
    transport=None,
    endpoint_is_signal_specific: bool = False,
):
    """Build an OTLP exporter with the default module importer."""
    return _build_otlp_exporter(
        signal,
        endpoint,
        protocol,
        headers,
        timeout=timeout,
        transport=transport,
        endpoint_is_signal_specific=endpoint_is_signal_specific,
        module_importer=importlib.import_module,
    )


def build_otlp_exporter_from_plan(
    plan: SignalExportPlan,
    *,
    allow_sdk_default_endpoint: bool = False,
    module_importer: Callable[[str], Any] = importlib.import_module,
):
    """Build an OTLP exporter from a resolved signal export plan."""
    return _build_otlp_exporter_from_plan(
        plan,
        allow_sdk_default_endpoint=allow_sdk_default_endpoint,
        module_importer=module_importer,
        exporter_builder=build_otlp_exporter,
    )


# ---------------------------------------------------------------------------
# Swappable global providers
# ---------------------------------------------------------------------------


def resolve_headers_and_service(
    spark_session,
    config: OtelConfig | None,
    endpoint: str,
    default_service: str,
    *,
    signal: str = "",
    table_header_key: str = "X-Databricks-UC-Table-Name",
) -> tuple[dict[str, str], str]:
    """Resolve OTLP headers and service name."""
    return _resolve_headers_and_service(
        spark_session,
        config,
        endpoint,
        default_service,
        signal=signal,
        table_header_key=table_header_key,
    )


def resolve_auth_headers(spark_session, config: OtelConfig | None, endpoint: str) -> dict[str, str]:
    """Resolve auth config into concrete HTTP headers.

    Standalone export entrypoints preserve their historical auto-precedence:
    bearer -> basic -> oauth -> native SDK.
    """
    return _resolve_auth_headers(
        spark_session,
        config,
        endpoint,
        auth_header_provider_cls=AuthHeaderProvider,
        oauth_token_fetcher=acquire_oauth_token_with_expiry,
        runtime_token_detector=detect_runtime_bearer_token,
        runtime_host_detector=detect_runtime_workspace_host,
        sdk_auth_headers=sdk_auth_headers,
    )
