"""Runtime configuration resolution for pyspark_otel."""

import os
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

from pyspark_otel._config_models import (
    DatabricksTables,
    OtelAuthConfig,
    OtelConfig,
    OtlpExporterDestination,
    OtlpTransportConfig,
    ResolvedAuthSettings,
    ResolvedRuntimeTarget,
    clean_mapping,
    ensure_auth_config,
    ensure_extra_exporters_config,
    ensure_tables_config,
    ensure_transport_config,
)
from pyspark_otel._config_utils import clean_str as _clean_str
from pyspark_otel._config_utils import (
    coalesce_str,
    conf_get,
    databricks_sdk_host,
    normalize_auth_mode,
    normalize_signal_names,
    parse_otlp_headers,
    resolve_databricks_profile,
    workspace_to_otlp_endpoint,
)

CONFIG_SOURCE_PRECEDENCE = (
    "explicit_config",
    "kwargs",
    "spark_conf",
    "environment",
    "databricks_profile",
    "databricks_runtime",
    "defaults",
)


@dataclass(frozen=True)
class ConfigResolutionReport:
    """Inspectable result from runtime config resolution."""

    config: OtelConfig
    precedence: tuple[str, ...]
    sources: dict[str, str]
    signals: tuple[str, ...] | None
    table_creation_requested: bool

    def as_dict(self) -> dict[str, object]:
        return {
            "precedence": self.precedence,
            "sources": dict(self.sources),
            "endpoint": self.config.endpoint,
            "profile": self.config.profile,
            "protocol": self.config.protocol or "http/protobuf",
            "service_name": self.config.service_name or "spark",
            "tables": self.config.tables.as_dict(),
            "auth_mode": self.config.auth.mode or "auto",
            "extra_exporters": len(self.config.extra_exporters),
            "signals": self.signals,
            "table_creation_requested": self.table_creation_requested,
        }


def _conf_present(spark_session, key: str) -> bool:
    return bool(conf_get(spark_session, key, ""))


def _env_present(*keys: str) -> bool:
    return any(bool(os.getenv(key)) for key in keys)


def _source_for_endpoint(
    spark_session,
    *,
    config: OtelConfig | None,
    endpoint: str | None,
    target: ResolvedRuntimeTarget | None,
) -> str:
    if endpoint:
        return "kwargs"
    if config is not None and (config.endpoint or config.profile):
        return "explicit_config"
    if _conf_present(spark_session, "spark.otel.exporter.otlp.endpoint"):
        return "spark_conf"
    if _env_present("PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT"):
        return "environment"
    if target is not None and target.hostname:
        return "databricks_profile"
    if target is not None and target.workspace_host:
        return "databricks_runtime"
    return "defaults"


def _source_for_service_name(
    spark_session,
    *,
    config: OtelConfig | None,
    service_name: str | None,
) -> str:
    if service_name:
        return "kwargs"
    if config is not None and config.service_name:
        return "explicit_config"
    if _conf_present(spark_session, "spark.otel.service.name"):
        return "spark_conf"
    if _env_present("PYSPARK_OTEL_SERVICE_NAME", "OTEL_SERVICE_NAME"):
        return "environment"
    return "defaults"


def _source_for_profile(spark_session, *, config: OtelConfig | None, profile: str | None) -> str:
    if profile:
        return "kwargs"
    if config is not None and config.profile:
        return "explicit_config"
    if _conf_present(spark_session, "spark.otel.databricks.profile"):
        return "spark_conf"
    if _env_present("PYSPARK_OTEL_DATABRICKS_PROFILE", "DATABRICKS_CONFIG_PROFILE"):
        return "environment"
    return "defaults"


def _source_for_tables(
    spark_session,
    *,
    config: OtelConfig | None,
    destination: str | None,
    traces_table: str | None,
    logs_table: str | None,
    metrics_table: str | None,
) -> str:
    if destination or traces_table or logs_table or metrics_table:
        return "kwargs"
    if config is not None and any(config.tables.as_dict().values()):
        return "explicit_config"
    if any(_conf_present(spark_session, key) for key, _, _ in _TABLE_SETTING_SPECS.values()) or _conf_present(
        spark_session, "spark.otel.databricks.destination"
    ):
        return "spark_conf"
    if _env_present(
        "PYSPARK_OTEL_DATABRICKS_DESTINATION",
        "PYSPARK_OTEL_DATABRICKS_TRACES_TABLE",
        "PYSPARK_OTEL_DATABRICKS_LOGS_TABLE",
        "PYSPARK_OTEL_DATABRICKS_METRICS_TABLE",
    ):
        return "environment"
    return "defaults"


def _source_for_auth(spark_session, auth: OtelAuthConfig | None) -> str:
    if auth is not None and auth != OtelAuthConfig():
        return "kwargs"
    if any(_conf_present(spark_session, spec[0]) for spec in _AUTH_SETTING_SPECS.values()):
        return "spark_conf"
    env_keys = [key for _conf_key, env_keys, _default in _AUTH_SETTING_SPECS.values() for key in env_keys]
    if _env_present(*env_keys, "PYSPARK_OTEL_AUTH_HEADERS"):
        return "environment"
    return "defaults"


def _source_for_transport(spark_session, transport: OtlpTransportConfig | None) -> str:
    if transport is not None and transport != OtlpTransportConfig():
        return "kwargs"
    if any(_conf_present(spark_session, spec[0]) for spec in _TRANSPORT_SETTING_SPECS.values()):
        return "spark_conf"
    env_keys = [key for _conf_key, env_keys in _TRANSPORT_SETTING_SPECS.values() for key in env_keys]
    if _env_present(*env_keys):
        return "environment"
    return "defaults"


def _source_for_extra_exporters(spark_session, config: OtelConfig | None) -> str:
    if config is not None and config.extra_exporters:
        return "explicit_config"
    if _conf_present(spark_session, "spark.otel.exporter.otlp.fanout.endpoint"):
        return "spark_conf"
    if _env_present("PYSPARK_OTEL_EXPORTER_OTLP_FANOUT_ENDPOINT", "OTEL_EXPORTER_OTLP_FANOUT_ENDPOINT"):
        return "environment"
    return "defaults"


def resolve_runtime_extra_exporters(
    explicit_exporters: Sequence[OtlpExporterDestination | Mapping[str, Any]] | None = None,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
) -> tuple[OtlpExporterDestination, ...]:
    """Resolve additional OTLP exporters from explicit config, Spark conf, and env."""
    resolved = list(ensure_extra_exporters_config(explicit_exporters))
    fanout_endpoint = coalesce_str(
        conf_getter(spark_session, "spark.otel.exporter.otlp.fanout.endpoint", ""),
        os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_FANOUT_ENDPOINT"),
        os.getenv("OTEL_EXPORTER_OTLP_FANOUT_ENDPOINT"),
    )
    if fanout_endpoint:
        fanout_protocol = coalesce_str(
            conf_getter(spark_session, "spark.otel.exporter.otlp.fanout.protocol", ""),
            os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_FANOUT_PROTOCOL"),
            os.getenv("OTEL_EXPORTER_OTLP_FANOUT_PROTOCOL"),
            default="http/protobuf",
        )
        fanout_headers = parse_otlp_headers(
            coalesce_str(
                conf_getter(spark_session, "spark.otel.exporter.otlp.fanout.headers", ""),
                os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_FANOUT_HEADERS"),
                os.getenv("OTEL_EXPORTER_OTLP_FANOUT_HEADERS"),
            )
        )
        fanout_signals = normalize_signal_names(
            coalesce_str(
                conf_getter(spark_session, "spark.otel.exporter.otlp.fanout.signals", ""),
                os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_FANOUT_SIGNALS"),
                os.getenv("OTEL_EXPORTER_OTLP_FANOUT_SIGNALS"),
            )
        )
        resolved.append(
            OtlpExporterDestination(
                endpoint=fanout_endpoint,
                protocol=fanout_protocol,
                headers=fanout_headers,
                signals=fanout_signals or ("traces", "metrics", "logs"),
            )
        )

    deduped: list[OtlpExporterDestination] = []
    seen: set[tuple[Any, ...]] = set()
    for dest in resolved:
        key = (
            dest.endpoint,
            dest.protocol,
            tuple(sorted(dict(dest.headers).items())),
            tuple(dest.signals),
        )
        if key in seen or not dest.endpoint:
            continue
        seen.add(key)
        deduped.append(dest)
    return tuple(deduped)


def resolve_runtime_target(
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
    explicit_endpoint: str = "",
    explicit_profile: str = "",
    explicit_protocol: str = "",
    explicit_service_name: str = "",
    service_name_override: str = "",
    default_service_name: str = "spark",
    workspace_host_resolver: Callable[[str], str] | None = None,
    workspace_host_after_profile: bool = False,
) -> ResolvedRuntimeTarget:
    """Resolve endpoint/profile/protocol/service using runtime precedence rules."""
    profile = resolve_databricks_profile(spark_session, explicit_profile)

    workspace_host = ""

    def _workspace_host() -> str:
        nonlocal workspace_host
        if not workspace_host and workspace_host_resolver is not None:
            workspace_host = _clean_str(workspace_host_resolver(profile))
        return workspace_host

    endpoint = coalesce_str(
        explicit_endpoint,
        conf_getter(spark_session, "spark.otel.exporter.otlp.endpoint", ""),
        os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT"),
        os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"),
    )
    hostname = ""
    if not endpoint and not workspace_host_after_profile:
        workspace_host = _workspace_host()
        if workspace_host:
            endpoint = workspace_to_otlp_endpoint(workspace_host)
    if not endpoint and profile:
        hostname = databricks_sdk_host(profile)
        if hostname:
            endpoint = workspace_to_otlp_endpoint(hostname)
    if not endpoint and workspace_host_after_profile:
        workspace_host = _workspace_host()
        if workspace_host:
            endpoint = workspace_to_otlp_endpoint(workspace_host)

    protocol = coalesce_str(
        explicit_protocol,
        conf_getter(spark_session, "spark.otel.exporter.otlp.protocol", ""),
        os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL"),
        os.getenv("OTEL_EXPORTER_OTLP_PROTOCOL"),
        default="http/protobuf",
    )
    service_name = coalesce_str(
        explicit_service_name,
        service_name_override,
        conf_getter(spark_session, "spark.otel.service.name", ""),
        os.getenv("PYSPARK_OTEL_SERVICE_NAME"),
        os.getenv("OTEL_SERVICE_NAME"),
        default=default_service_name,
    )
    return ResolvedRuntimeTarget(
        endpoint=endpoint,
        hostname=hostname,
        profile=profile,
        protocol=protocol,
        service_name=service_name,
        workspace_host=workspace_host,
    )


def resolve_runtime_otlp_headers(
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
    explicit_headers: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Resolve generic OTLP headers from env, Spark conf, and explicit headers."""
    headers: dict[str, str] = {}
    headers.update(parse_otlp_headers(os.getenv("OTEL_EXPORTER_OTLP_HEADERS", "")))
    headers.update(parse_otlp_headers(os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_HEADERS", "")))
    headers.update(parse_otlp_headers(conf_getter(spark_session, "spark.otel.exporter.otlp.headers", "")))
    headers.update(clean_mapping(explicit_headers))
    return headers


_SIGNAL_ENV_PARTS = {
    "traces": "TRACES",
    "metrics": "METRICS",
    "logs": "LOGS",
}
_TABLE_SETTING_SPECS = {
    "traces": ("spark.otel.databricks.traces.table", "PYSPARK_OTEL_DATABRICKS_TRACES_TABLE", "otel_spans"),
    "logs": ("spark.otel.databricks.logs.table", "PYSPARK_OTEL_DATABRICKS_LOGS_TABLE", "otel_logs"),
    "metrics": ("spark.otel.databricks.metrics.table", "PYSPARK_OTEL_DATABRICKS_METRICS_TABLE", "otel_metrics"),
}
_AUTH_SETTING_SPECS = {
    "mode": ("spark.otel.auth.mode", ("PYSPARK_OTEL_AUTH_MODE",), "auto"),
    "client_id": (
        "spark.otel.auth.client.id",
        ("PYSPARK_OTEL_AUTH_CLIENT_ID",),
        "",
    ),
    "client_secret": (
        "spark.otel.auth.client.secret",
        ("PYSPARK_OTEL_AUTH_CLIENT_SECRET",),
        "",
    ),
    "token": ("spark.otel.auth.token", ("PYSPARK_OTEL_AUTH_TOKEN",), ""),
    "token_url": (
        "spark.otel.auth.token.url",
        ("PYSPARK_OTEL_AUTH_TOKEN_URL",),
        "",
    ),
    "scopes": (
        "spark.otel.auth.scopes",
        ("PYSPARK_OTEL_AUTH_SCOPES",),
        "all-apis",
    ),
    "basic_username": (
        "spark.otel.auth.basic.username",
        ("PYSPARK_OTEL_AUTH_BASIC_USERNAME",),
        "",
    ),
    "basic_password": (
        "spark.otel.auth.basic.password",
        ("PYSPARK_OTEL_AUTH_BASIC_PASSWORD",),
        "",
    ),
}
_TRANSPORT_SETTING_SPECS = {
    "compression": (
        "spark.otel.exporter.otlp.compression",
        ("PYSPARK_OTEL_EXPORTER_OTLP_COMPRESSION", "OTEL_EXPORTER_OTLP_COMPRESSION"),
    ),
    "timeout": (
        "spark.otel.exporter.otlp.timeout",
        ("PYSPARK_OTEL_EXPORTER_OTLP_TIMEOUT", "OTEL_EXPORTER_OTLP_TIMEOUT"),
    ),
    "certificate_file": (
        "spark.otel.exporter.otlp.certificate.file",
        ("PYSPARK_OTEL_EXPORTER_OTLP_CERTIFICATE", "OTEL_EXPORTER_OTLP_CERTIFICATE"),
    ),
    "client_key_file": (
        "spark.otel.exporter.otlp.client.key.file",
        ("PYSPARK_OTEL_EXPORTER_OTLP_CLIENT_KEY", "OTEL_EXPORTER_OTLP_CLIENT_KEY"),
    ),
    "client_certificate_file": (
        "spark.otel.exporter.otlp.client.certificate.file",
        ("PYSPARK_OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE"),
    ),
}


def _signal_env_key(prefix: str, signal: str, setting: str) -> str:
    signal_part = _SIGNAL_ENV_PARTS.get(str(signal or "").strip().lower(), "")
    return f"{prefix}_{signal_part}_{setting}" if signal_part else ""


def _signal_conf_key(signal: str, setting: str) -> str:
    return f"spark.otel.exporter.otlp.{signal}.{setting}"


def _resolve_runtime_otlp_signal_setting(
    signal: str,
    setting: str,
    env_setting: str,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
    default: str = "",
) -> str:
    signal = str(signal or "").strip().lower()
    return coalesce_str(
        conf_getter(spark_session, _signal_conf_key(signal, setting), ""),
        os.getenv(_signal_env_key("PYSPARK_OTEL_EXPORTER_OTLP", signal, env_setting)),
        os.getenv(_signal_env_key("OTEL_EXPORTER_OTLP", signal, env_setting)),
        default=default,
    )


def _clean_timeout(value: str | float | int | None) -> float | None:
    clean = _clean_str(str(value)) if value is not None else ""
    if not clean:
        return None
    return max(0.0, float(clean))


def resolve_runtime_otlp_signal_endpoint(
    signal: str,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
) -> str:
    """Resolve a signal-specific OTLP endpoint, if configured."""
    return _resolve_runtime_otlp_signal_setting(
        signal,
        "endpoint",
        "ENDPOINT",
        spark_session=spark_session,
        conf_getter=conf_getter,
    )


def resolve_runtime_otlp_signal_protocol(
    signal: str,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
) -> str:
    """Resolve a signal-specific OTLP protocol, if configured."""
    return _resolve_runtime_otlp_signal_setting(
        signal,
        "protocol",
        "PROTOCOL",
        spark_session=spark_session,
        conf_getter=conf_getter,
    )


def resolve_runtime_otlp_signal_headers(
    signal: str,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
) -> dict[str, str]:
    """Resolve signal-specific OTLP headers, if configured."""
    signal = str(signal or "").strip().lower()
    headers: dict[str, str] = {}
    for prefix in ("OTEL_EXPORTER_OTLP", "PYSPARK_OTEL_EXPORTER_OTLP"):
        headers.update(parse_otlp_headers(os.getenv(_signal_env_key(prefix, signal, "HEADERS"), "")))
    headers.update(parse_otlp_headers(conf_getter(spark_session, _signal_conf_key(signal, "headers"), "")))
    return headers


def resolve_runtime_otlp_signal_transport(
    signal: str,
    base_transport: OtlpTransportConfig,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
) -> OtlpTransportConfig:
    """Apply signal-specific OTLP transport overrides to a base transport config."""
    def _setting(setting: str, env_setting: str) -> str:
        return _resolve_runtime_otlp_signal_setting(
            signal,
            setting,
            env_setting,
            spark_session=spark_session,
            conf_getter=conf_getter,
        )

    timeout_value = _setting("timeout", "TIMEOUT")
    timeout_configured = timeout_value is not None and str(timeout_value).strip() != ""
    return OtlpTransportConfig(
        compression=coalesce_str(_setting("compression", "COMPRESSION"), base_transport.compression),
        timeout=_clean_timeout(timeout_value) if timeout_configured else base_transport.timeout,
        certificate_file=coalesce_str(_setting("certificate.file", "CERTIFICATE"), base_transport.certificate_file),
        client_key_file=coalesce_str(_setting("client.key.file", "CLIENT_KEY"), base_transport.client_key_file),
        client_certificate_file=coalesce_str(
            _setting("client.certificate.file", "CLIENT_CERTIFICATE"),
            base_transport.client_certificate_file,
        ),
    )


def _destination_catalog_schema(
    explicit_destination: str | None = None,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
) -> tuple[str, str]:
    """Return catalog/schema from the Databricks destination shorthand."""
    destination = str(
        coalesce_str(
            explicit_destination,
            conf_getter(spark_session, "spark.otel.databricks.destination", ""),
            os.getenv("PYSPARK_OTEL_DATABRICKS_DESTINATION"),
        )
    ).strip()
    if not destination:
        return "", ""
    parts = destination.split(".")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError("destination must be catalog.schema")
    return parts[0], parts[1]


def _destination_default_tables(
    explicit_destination: str | None = None,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
) -> DatabricksTables:
    catalog, schema = _destination_catalog_schema(
        explicit_destination,
        spark_session=spark_session,
        conf_getter=conf_getter,
    )
    if not catalog or not schema:
        return DatabricksTables()
    return DatabricksTables.from_catalog_schema(catalog, schema)


def _normalize_signal_filter(signals: Sequence[str] | str | None) -> tuple[str, ...] | None:
    if signals is None:
        return None
    normalized = normalize_signal_names(signals)
    if not normalized:
        raise ValueError("signals must include at least one of: traces, metrics, logs")
    return normalized


def _filter_tables_for_signals(tables: DatabricksTables, signals: Sequence[str] | str | None) -> DatabricksTables:
    normalized = _normalize_signal_filter(signals)
    if normalized is None:
        return tables
    enabled = set(normalized)
    return DatabricksTables(
        traces=tables.traces if "traces" in enabled else "",
        logs=tables.logs if "logs" in enabled else "",
        metrics=tables.metrics if "metrics" in enabled else "",
    )


def resolve_runtime_tables(
    explicit_tables: DatabricksTables | None,
    *,
    explicit_destination: str | None = None,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
    traces_override: str = "",
    logs_override: str = "",
    metrics_override: str = "",
    signals: Sequence[str] | str | None = None,
) -> DatabricksTables:
    """Resolve runtime table names before validation policy is applied."""
    tables = ensure_tables_config(explicit_tables)
    destination_tables = _destination_default_tables(
        explicit_destination,
        spark_session=spark_session,
        conf_getter=conf_getter,
    )
    overrides = {"traces": traces_override, "logs": logs_override, "metrics": metrics_override}
    resolved = DatabricksTables(
        **{
            signal: coalesce_str(
                getattr(tables, signal),
                overrides[signal],
                conf_getter(spark_session, conf_key, ""),
                os.getenv(env_key),
                getattr(destination_tables, signal),
            )
            for signal, (conf_key, env_key, _default) in _TABLE_SETTING_SPECS.items()
        }
    )
    return _filter_tables_for_signals(resolved, signals)


def resolve_runtime_auth_settings(
    explicit_auth: OtelAuthConfig | None,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
) -> ResolvedAuthSettings:
    """Resolve auth fields and auth-specific static headers for a runtime."""
    auth = ensure_auth_config(explicit_auth)
    settings = {
        field: coalesce_str(
            getattr(auth, field),
            conf_getter(spark_session, conf_key, ""),
            *(os.getenv(key) for key in env_keys),
            default=default,
        )
        for field, (conf_key, env_keys, default) in _AUTH_SETTING_SPECS.items()
    }

    return ResolvedAuthSettings(
        mode=normalize_auth_mode(settings["mode"]),
        client_id=settings["client_id"],
        client_secret=settings["client_secret"],
        token=settings["token"],
        token_url=settings["token_url"],
        scopes=settings["scopes"],
        basic_username=settings["basic_username"],
        basic_password=settings["basic_password"],
        headers={
            **parse_otlp_headers(os.getenv("PYSPARK_OTEL_AUTH_HEADERS", "")),
            **parse_otlp_headers(conf_getter(spark_session, "spark.otel.auth.headers", "")),
            **clean_mapping(auth.headers),
        },
    )


def resolve_runtime_transport_settings(
    explicit_transport: OtlpTransportConfig | None,
    *,
    spark_session=None,
    conf_getter: Callable[[object, str, str], str] = conf_get,
) -> OtlpTransportConfig:
    """Resolve OTLP transport settings from explicit config, Spark conf, and env."""
    transport = ensure_transport_config(explicit_transport)

    def transport_value(field: str) -> str:
        if field == "timeout" and transport.timeout is not None:
            return str(transport.timeout)
        return getattr(transport, field)

    values = {
        field: coalesce_str(
            transport_value(field),
            conf_getter(spark_session, conf_key, ""),
            *(os.getenv(key) for key in env_keys),
        )
        for field, (conf_key, env_keys) in _TRANSPORT_SETTING_SPECS.items()
    }
    return OtlpTransportConfig(
        compression=values["compression"],
        timeout=_clean_timeout(values["timeout"]),
        certificate_file=values["certificate_file"],
        client_key_file=values["client_key_file"],
        client_certificate_file=values["client_certificate_file"],
    )


def _copy_config(
    config: OtelConfig,
    *,
    tables: DatabricksTables | None = None,
) -> OtelConfig:
    """Return a normalized OtelConfig copy used by shared resolution paths."""
    resolved_endpoint = config.endpoint
    if not resolved_endpoint and config.profile:
        profile_host = databricks_sdk_host(config.profile)
        if profile_host:
            resolved_endpoint = workspace_to_otlp_endpoint(profile_host)
    return replace(
        config,
        endpoint=resolved_endpoint,
        headers=dict(config.headers),
        tables=tables or config.tables,
    )

def _resolve_config_from_explicit_config(
    config: OtelConfig,
    *,
    spark_session=None,
    destination: str | None = None,
    profile: str | None = None,
    traces_table: str | None = None,
    logs_table: str | None = None,
    metrics_table: str | None = None,
    signals: Sequence[str] | str | None = None,
) -> OtelConfig:
    effective_config = replace(config, profile=coalesce_str(profile, config.profile)) if profile else config
    resolved_headers = resolve_runtime_otlp_headers(
        spark_session=spark_session,
        conf_getter=conf_get,
        explicit_headers=effective_config.headers,
    )
    destination_catalog, destination_schema = _destination_catalog_schema(destination)
    catalog_name = destination_catalog
    schema_name = destination_schema
    tables = (
        DatabricksTables.from_catalog_schema(
            catalog_name,
            schema_name,
            traces_table=traces_table or "otel_spans",
            logs_table=logs_table or "otel_logs",
            metrics_table=metrics_table or "otel_metrics",
        )
        if catalog_name and schema_name
        else None
    )
    base = _copy_config(effective_config, tables=tables)
    return replace(
        base,
        headers=resolved_headers,
        tables=_filter_tables_for_signals(base.tables, signals),
    )


def _resolve_config_tables(
    spark_session=None,
    *,
    destination: str | None = None,
    traces_table: str | None = None,
    logs_table: str | None = None,
    metrics_table: str | None = None,
    signals: Sequence[str] | str | None = None,
) -> tuple[DatabricksTables, str, str]:
    destination_catalog, destination_schema = _destination_catalog_schema(destination, spark_session=spark_session)
    catalog_name = destination_catalog
    schema_name = destination_schema
    runtime_tables = resolve_runtime_tables(
        DatabricksTables(
            traces=traces_table or "",
            logs=logs_table or "",
            metrics=metrics_table or "",
        ),
        spark_session=spark_session,
        conf_getter=conf_get,
        explicit_destination=destination,
        signals=signals,
    )

    def _qualify(table: str) -> str:
        if not table or table.count(".") >= 2:
            return table
        if catalog_name and schema_name:
            return f"{catalog_name}.{schema_name}.{table}"
        return table

    def _table(signal: str, default: str) -> str:
        return _qualify(
            coalesce_str(
                getattr(runtime_tables, signal),
                default=default if catalog_name and schema_name else "",
            )
        )

    resolved_tables = DatabricksTables(
        traces=_table("traces", "otel_spans"),
        logs=_table("logs", "otel_logs"),
        metrics=_table("metrics", "otel_metrics"),
    )
    return (
        _filter_tables_for_signals(resolved_tables, signals),
        catalog_name,
        schema_name,
    )


def _resolved_auth_config(
    auth: OtelAuthConfig | None,
    configured_mode: str,
    resolved_auth: ResolvedAuthSettings,
) -> OtelAuthConfig:
    has_auth_values = any(
        getattr(resolved_auth, name)
        for name in (
            "client_id",
            "client_secret",
            "token",
            "token_url",
            "basic_username",
            "basic_password",
            "headers",
        )
    )
    has_auth_values = has_auth_values or bool(
        (auth is not None and auth.scopes)
        or resolved_auth.scopes != ResolvedAuthSettings().scopes
    )
    if not configured_mode and not has_auth_values and (auth is None or auth == OtelAuthConfig()):
        return OtelAuthConfig()
    return OtelAuthConfig(
        mode=resolved_auth.mode,
        client_id=resolved_auth.client_id,
        client_secret=resolved_auth.client_secret,
        token=resolved_auth.token,
        token_url=resolved_auth.token_url,
        scopes=resolved_auth.scopes,
        basic_username=resolved_auth.basic_username,
        basic_password=resolved_auth.basic_password,
        headers=dict(resolved_auth.headers),
    )


def _resolve_config_target(
    spark_session,
    endpoint: str | None,
    service_name: str | None,
    profile: str | None,
) -> ResolvedRuntimeTarget:
    from pyspark_otel._export_auth import detect_runtime_workspace_host

    return resolve_runtime_target(
        spark_session=spark_session,
        conf_getter=conf_get,
        explicit_endpoint=endpoint or "",
        explicit_profile=profile or "",
        explicit_service_name=service_name or "",
        default_service_name="spark",
        workspace_host_resolver=lambda profile: detect_runtime_workspace_host(
            spark_session,
            profile=profile,
            conf_getter=conf_get,
        ),
        workspace_host_after_profile=True,
    )


def _configured_protocol(spark_session) -> str:
    return coalesce_str(
        conf_get(spark_session, "spark.otel.exporter.otlp.protocol"),
        os.getenv("PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL"),
        os.getenv("OTEL_EXPORTER_OTLP_PROTOCOL"),
    )


def _configured_auth_mode(auth: OtelAuthConfig | None, spark_session) -> str:
    return coalesce_str(
        auth.mode if auth is not None else "",
        conf_get(spark_session, "spark.otel.auth.mode"),
        os.getenv("PYSPARK_OTEL_AUTH_MODE"),
    )


def _runtime_resolved_config(
    spark_session,
    *,
    target: ResolvedRuntimeTarget,
    tables: DatabricksTables,
    auth: OtelAuthConfig | None,
    transport: OtlpTransportConfig | None,
) -> OtelConfig:
    resolved_auth = resolve_runtime_auth_settings(auth, spark_session=spark_session, conf_getter=conf_get)
    return OtelConfig(
        endpoint=target.endpoint,
        profile=target.profile,
        protocol=_configured_protocol(spark_session),
        service_name=target.service_name,
        headers=resolve_runtime_otlp_headers(spark_session=spark_session, conf_getter=conf_get),
        tables=tables,
        auth=_resolved_auth_config(auth, _configured_auth_mode(auth, spark_session), resolved_auth),
        transport=resolve_runtime_transport_settings(transport, spark_session=spark_session, conf_getter=conf_get),
        extra_exporters=resolve_runtime_extra_exporters(None, spark_session=spark_session, conf_getter=conf_get),
    )


def _create_runtime_tables_if_requested(
    spark_session,
    tables: DatabricksTables,
    catalog_name: str,
    schema_name: str,
    *,
    create_tables: bool,
    raise_on_error: bool,
) -> None:
    if not (create_tables and catalog_name and schema_name and spark_session is not None):
        return
    try:
        from pyspark_otel.tables import ensure_table

        signal_tables = {
            "logs": tables.logs,
            "traces": tables.traces,
            "metrics": tables.metrics,
        }
        for signal, fq_table in signal_tables.items():
            if not fq_table:
                continue
            ensure_table(
                spark_session,
                catalog_name,
                schema_name,
                fq_table.rsplit(".", 1)[-1],
                signal,
            )
    except Exception:
        if raise_on_error:
            raise


def resolve_config_report(
    spark_session=None,
    *,
    destination: str | None = None,
    traces_table: str | None = None,
    logs_table: str | None = None,
    metrics_table: str | None = None,
    endpoint: str | None = None,
    profile: str | None = None,
    service_name: str | None = None,
    auth: OtelAuthConfig | None = None,
    transport: OtlpTransportConfig | None = None,
    config: OtelConfig | None = None,
    create_tables: bool = True,
    signals: Sequence[str] | str | None = None,
    raise_on_error: bool = False,
) -> ConfigResolutionReport:
    """Resolve an OtelConfig and report which source supplied each major field."""
    normalized_signals = _normalize_signal_filter(signals)
    if config is not None:
        resolved = _resolve_config_from_explicit_config(
            config,
            spark_session=spark_session,
            destination=destination,
            profile=profile,
            traces_table=traces_table,
            logs_table=logs_table,
            metrics_table=metrics_table,
            signals=signals,
        )
        target = (
            ResolvedRuntimeTarget(
                endpoint=resolved.endpoint,
                hostname=databricks_sdk_host(resolved.profile) if resolved.profile else "",
                profile=resolved.profile,
                protocol=resolved.protocol,
                service_name=resolved.service_name,
            )
            if resolved.endpoint or resolved.profile
            else None
        )
        return ConfigResolutionReport(
            config=resolved,
            precedence=CONFIG_SOURCE_PRECEDENCE,
            sources={
                "endpoint": _source_for_endpoint(
                    spark_session,
                    config=config,
                    endpoint=endpoint,
                    target=target,
                ),
                "profile": _source_for_profile(spark_session, config=config, profile=profile),
                "service_name": _source_for_service_name(
                    spark_session,
                    config=config,
                    service_name=service_name,
                ),
                "tables": _source_for_tables(
                    spark_session,
                    config=config,
                    destination=destination,
                    traces_table=traces_table,
                    logs_table=logs_table,
                    metrics_table=metrics_table,
                ),
                "auth": "explicit_config" if config.auth != OtelAuthConfig() else _source_for_auth(spark_session, auth),
                "transport": (
                    "explicit_config"
                    if config.transport != OtlpTransportConfig()
                    else _source_for_transport(spark_session, transport)
                ),
                "extra_exporters": _source_for_extra_exporters(spark_session, config),
            },
            signals=normalized_signals,
            table_creation_requested=False,
        )

    tables, catalog_name, schema_name = _resolve_config_tables(
        spark_session,
        destination=destination,
        traces_table=traces_table,
        logs_table=logs_table,
        metrics_table=metrics_table,
        signals=signals,
    )
    target = _resolve_config_target(spark_session, endpoint, service_name, profile)

    resolved = _runtime_resolved_config(
        spark_session,
        target=target,
        tables=tables,
        auth=auth,
        transport=transport,
    )
    _create_runtime_tables_if_requested(
        spark_session,
        tables,
        catalog_name,
        schema_name,
        create_tables=create_tables,
        raise_on_error=raise_on_error,
    )
    return ConfigResolutionReport(
        config=resolved,
        precedence=CONFIG_SOURCE_PRECEDENCE,
        sources={
            "endpoint": _source_for_endpoint(
                spark_session,
                config=config,
                endpoint=endpoint,
                target=target,
            ),
            "profile": _source_for_profile(spark_session, config=config, profile=profile),
            "service_name": _source_for_service_name(
                spark_session,
                config=config,
                service_name=service_name,
            ),
            "tables": _source_for_tables(
                spark_session,
                config=config,
                destination=destination,
                traces_table=traces_table,
                logs_table=logs_table,
                metrics_table=metrics_table,
            ),
            "auth": _source_for_auth(spark_session, auth),
            "transport": _source_for_transport(spark_session, transport),
            "extra_exporters": _source_for_extra_exporters(spark_session, config),
        },
        signals=normalized_signals,
        table_creation_requested=bool(create_tables and catalog_name and schema_name and spark_session is not None),
    )


def resolve_config(
    spark_session=None,
    *,
    destination: str | None = None,
    traces_table: str | None = None,
    logs_table: str | None = None,
    metrics_table: str | None = None,
    endpoint: str | None = None,
    profile: str | None = None,
    service_name: str | None = None,
    auth: OtelAuthConfig | None = None,
    transport: OtlpTransportConfig | None = None,
    config: OtelConfig | None = None,
    create_tables: bool = True,
    signals: Sequence[str] | str | None = None,
    raise_on_error: bool = False,
) -> OtelConfig:
    """Resolve an OtelConfig from explicit kwargs, spark conf, and env vars."""
    return resolve_config_report(
        spark_session,
        destination=destination,
        traces_table=traces_table,
        logs_table=logs_table,
        metrics_table=metrics_table,
        endpoint=endpoint,
        profile=profile,
        service_name=service_name,
        auth=auth,
        transport=transport,
        config=config,
        create_tables=create_tables,
        signals=signals,
        raise_on_error=raise_on_error,
    ).config
