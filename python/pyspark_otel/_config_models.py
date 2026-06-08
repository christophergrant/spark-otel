"""Configuration data models and normalization helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from pyspark_otel._config_utils import (
    clean_str as _clean_str,
)
from pyspark_otel._config_utils import (
    coalesce_str,
    normalize_otlp_compression,
    normalize_signal_names,
)
from pyspark_otel._config_utils import (
    mapping_fingerprint as _mapping_fingerprint,
)
from pyspark_otel._config_utils import (
    secret_fingerprint as _secret_fingerprint,
)


@dataclass(frozen=True)
class DatabricksTables:
    """Unity Catalog table names for OTLP signal routing."""

    traces: str = ""
    logs: str = ""
    metrics: str = ""

    @classmethod
    def from_catalog_schema(
        cls,
        catalog: str,
        schema: str,
        traces_table: str = "otel_spans",
        logs_table: str = "otel_logs",
        metrics_table: str = "otel_metrics",
    ) -> DatabricksTables:
        """Build table names from a catalog + schema + short table names."""
        prefix = f"{_clean_str(catalog)}.{_clean_str(schema)}"
        tables = cls(
            traces=f"{prefix}.{_clean_str(traces_table)}",
            logs=f"{prefix}.{_clean_str(logs_table)}",
            metrics=f"{prefix}.{_clean_str(metrics_table)}",
        )
        tables.validate(require_all=True)
        return tables

    def as_dict(self) -> dict[str, str]:
        """Return ``{"traces": ..., "logs": ..., "metrics": ...}``."""
        return {
            "traces": _clean_str(self.traces),
            "logs": _clean_str(self.logs),
            "metrics": _clean_str(self.metrics),
        }

    def validate(self, require_all: bool = False) -> None:
        """Raise ``ValueError`` if any non-empty table name isn't ``catalog.schema.table``."""
        values = self.as_dict()
        if require_all:
            missing = [signal for signal, table in values.items() if not table]
            if missing:
                raise ValueError("Missing Databricks UC table names for: " + ", ".join(sorted(missing)))
        for signal, table in values.items():
            if not table:
                continue
            _validate_uc_table_name(table, signal)


@dataclass(frozen=True)
class OtelAuthConfig:
    """Authentication settings passed to the OTel SDK pipeline."""

    mode: str = ""
    client_id: str = ""
    client_secret: str = field(default="", repr=False)
    token: str = field(default="", repr=False)
    token_url: str = ""
    scopes: str = ""
    basic_username: str = ""
    basic_password: str = field(default="", repr=False)
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "headers", clean_mapping(self.headers))


@dataclass(frozen=True)
class OtlpTransportConfig:
    """OTLP transport options shared across Python exporters."""

    compression: str = ""
    timeout: float | None = None
    certificate_file: str = ""
    client_key_file: str = ""
    client_certificate_file: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "compression", normalize_otlp_compression(self.compression))
        if self.timeout is not None:
            object.__setattr__(self, "timeout", max(0.0, float(self.timeout)))
        object.__setattr__(self, "certificate_file", _clean_str(self.certificate_file))
        object.__setattr__(self, "client_key_file", _clean_str(self.client_key_file))
        object.__setattr__(
            self,
            "client_certificate_file",
            _clean_str(self.client_certificate_file),
        )
        if self.client_key_file and not self.client_certificate_file:
            raise ValueError("client_key_file requires client_certificate_file")


@dataclass(frozen=True)
class OtlpExporterDestination:
    """One additional OTLP destination used for fan-out export."""

    endpoint: str = ""
    protocol: str = "http/protobuf"
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    signals: tuple[str, ...] = ("traces", "metrics", "logs")

    def __post_init__(self) -> None:
        protocol = _clean_str(self.protocol).lower() or "http/protobuf"
        if protocol not in {"http/protobuf", "grpc"}:
            raise ValueError(
                f"Unsupported OTLP protocol {self.protocol!r}; must be 'http/protobuf' or 'grpc'"
            )
        signals = normalize_signal_names(self.signals) or ("traces", "metrics", "logs")
        object.__setattr__(self, "endpoint", _clean_str(self.endpoint))
        object.__setattr__(self, "protocol", protocol)
        object.__setattr__(self, "headers", clean_mapping(self.headers))
        object.__setattr__(self, "signals", signals)


@dataclass(frozen=True)
class OtelConfig:
    """Top-level configuration for pyspark-otel instrumentation."""

    endpoint: str = ""
    profile: str = ""
    protocol: str = ""
    service_name: str = ""
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    tables: DatabricksTables = field(default_factory=DatabricksTables)
    auth: OtelAuthConfig = field(default_factory=OtelAuthConfig)
    transport: OtlpTransportConfig = field(default_factory=OtlpTransportConfig)
    extra_exporters: tuple[OtlpExporterDestination, ...] = ()

    def __post_init__(self) -> None:
        transport = ensure_transport_config(self.transport)
        if transport is not self.transport:
            object.__setattr__(self, "transport", transport)
        object.__setattr__(
            self,
            "extra_exporters",
            ensure_extra_exporters_config(self.extra_exporters),
        )
        if self.protocol:
            protocol = self.protocol.strip().lower()
            if protocol not in ("http/protobuf", "grpc"):
                raise ValueError(
                    f"Unsupported OTLP protocol {self.protocol!r}; must be 'http/protobuf' or 'grpc'"
                )
            if protocol == "grpc" and not self.endpoint:
                raise ValueError("endpoint must be non-empty when protocol is 'grpc'")

    @classmethod
    def for_unity_catalog(
        cls,
        catalog: str,
        schema: str,
        *,
        traces_table: str = "otel_spans",
        logs_table: str = "otel_logs",
        metrics_table: str = "otel_metrics",
        endpoint: str = "",
        profile: str = "",
        protocol: str = "",
        service_name: str = "",
        headers: Mapping[str, str] | None = None,
        auth: OtelAuthConfig | None = None,
        transport: OtlpTransportConfig | None = None,
        extra_exporters: Sequence[OtlpExporterDestination | Mapping[str, Any]] | None = None,
    ) -> OtelConfig:
        """Create config targeting Databricks UC tables in the given catalog/schema."""
        return cls(
            endpoint=endpoint,
            profile=profile,
            protocol=protocol,
            service_name=service_name,
            headers=dict(headers or {}),
            tables=DatabricksTables.from_catalog_schema(
                catalog=catalog,
                schema=schema,
                traces_table=traces_table,
                logs_table=logs_table,
                metrics_table=metrics_table,
            ),
            auth=auth or OtelAuthConfig(),
            transport=transport or OtlpTransportConfig(),
            extra_exporters=ensure_extra_exporters_config(extra_exporters),
        )

    @classmethod
    def for_otel_endpoint(
        cls,
        *,
        endpoint: str = "",
        profile: str = "",
        protocol: str = "",
        service_name: str = "",
        headers: Mapping[str, str] | None = None,
        auth: OtelAuthConfig | None = None,
        transport: OtlpTransportConfig | None = None,
        extra_exporters: Sequence[OtlpExporterDestination | Mapping[str, Any]] | None = None,
        traces_table: str = "",
        logs_table: str = "",
        metrics_table: str = "",
    ) -> OtelConfig:
        """Create config for a generic OTLP endpoint with optional UC table routing."""
        return cls(
            endpoint=endpoint,
            profile=profile,
            protocol=protocol,
            service_name=service_name,
            headers=dict(headers or {}),
            tables=DatabricksTables(
                traces=_clean_str(traces_table),
                logs=_clean_str(logs_table),
                metrics=_clean_str(metrics_table),
            ),
            auth=auth or OtelAuthConfig(),
            transport=transport or OtlpTransportConfig(),
            extra_exporters=ensure_extra_exporters_config(extra_exporters),
        )


@dataclass(frozen=True)
class ResolvedRuntimeTarget:
    """Resolved endpoint/profile/protocol/service settings for a runtime."""

    endpoint: str = ""
    hostname: str = ""
    profile: str = ""
    protocol: str = "http/protobuf"
    service_name: str = ""
    workspace_host: str = ""


@dataclass(frozen=True)
class ResolvedAuthSettings:
    """Resolved auth field values and auth-specific static headers."""

    mode: str = "auto"
    client_id: str = ""
    client_secret: str = field(default="", repr=False)
    token: str = field(default="", repr=False)
    token_url: str = ""
    scopes: str = "all-apis"
    basic_username: str = ""
    basic_password: str = field(default="", repr=False)
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)


@dataclass(frozen=True)
class ResolvedRuntimeConfig:
    """Resolved runtime settings used by Connect and SDP instrumentation."""

    endpoint: str = ""
    hostname: str = ""
    profile: str = ""
    protocol: str = "http/protobuf"
    service_name: str = ""
    headers: Mapping[str, str] = field(default_factory=dict, repr=False)
    tables: DatabricksTables = field(default_factory=DatabricksTables)
    auth: ResolvedAuthSettings = field(default_factory=ResolvedAuthSettings)
    transport: OtlpTransportConfig = field(default_factory=OtlpTransportConfig)
    extra_exporters: tuple[OtlpExporterDestination, ...] = ()
    workspace_host: str = ""
    app_name: str = ""
    auth_provider: Any = None

    def fingerprint(self) -> tuple[Any, ...]:
        headers = _mapping_fingerprint(self.headers)
        auth_headers = _mapping_fingerprint(self.auth.headers)
        extra_exporters = tuple(
            (
                exporter.endpoint,
                exporter.protocol,
                _mapping_fingerprint(exporter.headers),
                tuple(exporter.signals),
            )
            for exporter in self.extra_exporters
        )
        return (
            self.endpoint,
            self.hostname,
            self.service_name,
            self.protocol,
            self.profile,
            self.app_name,
            headers,
            auth_headers,
            self.auth.mode,
            self.auth.client_id,
            _secret_fingerprint(self.auth.client_secret),
            _secret_fingerprint(self.auth.token),
            self.auth.token_url,
            self.auth.scopes,
            self.auth.basic_username,
            _secret_fingerprint(self.auth.basic_password),
            self.tables.traces,
            self.tables.logs,
            self.tables.metrics,
            self.transport.compression,
            self.transport.certificate_file,
            self.transport.client_key_file,
            self.transport.client_certificate_file,
            extra_exporters,
            self.workspace_host,
        )

    def to_otel_config(self, base_config: OtelConfig | None = None) -> OtelConfig:
        base_config = base_config or OtelConfig()
        return OtelConfig(
            endpoint=coalesce_str(self.endpoint, base_config.endpoint),
            profile=coalesce_str(self.profile, base_config.profile),
            protocol=coalesce_str(self.protocol, base_config.protocol),
            service_name=coalesce_str(self.service_name, base_config.service_name),
            headers=dict(self.headers or base_config.headers or {}),
            tables=self.tables if isinstance(self.tables, DatabricksTables) else base_config.tables,
            auth=OtelAuthConfig(
                mode=coalesce_str(self.auth.mode, base_config.auth.mode),
                client_id=coalesce_str(self.auth.client_id, base_config.auth.client_id),
                client_secret=coalesce_str(self.auth.client_secret, base_config.auth.client_secret),
                token=coalesce_str(self.auth.token, base_config.auth.token),
                token_url=coalesce_str(self.auth.token_url, base_config.auth.token_url),
                scopes=coalesce_str(self.auth.scopes, base_config.auth.scopes),
                basic_username=coalesce_str(self.auth.basic_username, base_config.auth.basic_username),
                basic_password=coalesce_str(self.auth.basic_password, base_config.auth.basic_password),
                headers=dict(self.auth.headers or base_config.auth.headers or {}),
            ),
            transport=self.transport or base_config.transport,
            extra_exporters=self.extra_exporters or base_config.extra_exporters,
        )


def clean_mapping(mapping: Mapping[str, str] | None) -> dict[str, str]:
    """Return only non-empty string header pairs from *mapping*."""
    return {str(key): str(value) for key, value in dict(mapping or {}).items() if _clean_str(key) and _clean_str(value)}


def ensure_tables_config(tables: DatabricksTables | None) -> DatabricksTables:
    """Validate and normalize a DatabricksTables value."""
    if tables is None:
        return DatabricksTables()
    if not isinstance(tables, DatabricksTables):
        raise TypeError("config.tables must be a DatabricksTables instance")
    return tables


def ensure_auth_config(auth: OtelAuthConfig | None) -> OtelAuthConfig:
    """Validate and normalize an OtelAuthConfig value."""
    if auth is None:
        return OtelAuthConfig()
    if not isinstance(auth, OtelAuthConfig):
        raise TypeError("config.auth must be an OtelAuthConfig instance")
    return auth


def ensure_transport_config(transport: OtlpTransportConfig | None) -> OtlpTransportConfig:
    """Validate and normalize an OtlpTransportConfig value."""
    if transport is None:
        return OtlpTransportConfig()
    if not isinstance(transport, OtlpTransportConfig):
        raise TypeError("config.transport must be an OtlpTransportConfig instance")
    return transport


def ensure_extra_exporters_config(
    extra_exporters: Sequence[OtlpExporterDestination | Mapping[str, Any]] | None,
) -> tuple[OtlpExporterDestination, ...]:
    """Validate and normalize extra OTLP fan-out exporters."""
    if extra_exporters is None:
        return ()
    normalized: list[OtlpExporterDestination] = []
    for dest in extra_exporters:
        if isinstance(dest, OtlpExporterDestination):
            normalized.append(dest)
            continue
        if isinstance(dest, Mapping):
            normalized.append(
                OtlpExporterDestination(
                    endpoint=str(dest.get("endpoint", "")),
                    protocol=str(dest.get("protocol", "http/protobuf")),
                    headers=dest.get("headers") or {},
                    signals=dest.get("signals") or ("traces", "metrics", "logs"),
                )
            )
            continue
        raise TypeError("config.extra_exporters items must be OtlpExporterDestination instances or mappings")
    return tuple(normalized)


def _validate_uc_table_name(table_name: str, signal: str) -> None:
    parts = [p.strip() for p in table_name.split(".")]
    if len(parts) != 3 or any(not p for p in parts):
        raise ValueError(f"Invalid {signal} table '{table_name}'. Expected format: catalog.schema.table")


for _public_class in (
    DatabricksTables,
    OtelAuthConfig,
    OtlpTransportConfig,
    OtlpExporterDestination,
    OtelConfig,
    ResolvedRuntimeTarget,
    ResolvedAuthSettings,
    ResolvedRuntimeConfig,
):
    _public_class.__module__ = "pyspark_otel.config"
