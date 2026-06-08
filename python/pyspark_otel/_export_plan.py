"""Shared OTLP export planning primitives."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from pyspark_otel.config import OtelConfig, OtlpTransportConfig

SignalName = Literal["logs", "metrics", "traces"]


@dataclass(frozen=True)
class SignalExportPlan:
    """Resolved OTLP export settings for one signal destination."""

    signal: SignalName
    endpoint: str = ""
    protocol: str = "http/protobuf"
    headers: dict[str, str] = field(default_factory=dict)
    transport: OtlpTransportConfig | None = None
    timeout: float | None = None
    table: str = ""
    auth_provider: Any = None
    endpoint_is_signal_specific: bool = False


@dataclass(frozen=True)
class RuntimeExportPlan:
    """Resolved OTLP export settings shared by runtime-specific installers."""

    endpoint: str
    protocol: str
    headers: dict[str, str]
    transport: OtlpTransportConfig | None = None
    timeout: float | None = None
    tables: Mapping[str, str] = field(default_factory=dict)
    extra_exporters: tuple[Any, ...] = ()
    auth_provider: Any = None
    endpoint_is_signal_specific: bool = False

    def primary(self, signal: SignalName) -> SignalExportPlan:
        return primary_signal_export_plan(
            signal,
            endpoint=self.endpoint,
            protocol=self.protocol,
            headers=self.headers,
            table=str(self.tables.get(signal, "") or ""),
            transport=self.transport,
            timeout=self.timeout,
            auth_provider=self.auth_provider,
            endpoint_is_signal_specific=self.endpoint_is_signal_specific,
        )

    def extra(self, signal: SignalName, *, timeout: float | None = 10) -> list[SignalExportPlan]:
        return extra_signal_export_plans(
            signal,
            self.extra_exporters,
            transport=self.transport,
            timeout=timeout,
        )


def headers_for_signal_table(headers: Mapping[str, str] | None, table: str = "") -> dict[str, str]:
    """Return headers with UC table routing added for one signal."""
    resolved = dict(headers or {})
    if table:
        resolved["X-Databricks-UC-Table-Name"] = table
    return resolved


def primary_signal_export_plan(
    signal: SignalName,
    *,
    endpoint: str,
    protocol: str,
    headers: Mapping[str, str] | None,
    table: str = "",
    transport: OtlpTransportConfig | None = None,
    timeout: float | None = None,
    auth_provider: Any = None,
    endpoint_is_signal_specific: bool = False,
) -> SignalExportPlan:
    """Build the primary export plan for one signal."""
    return SignalExportPlan(
        signal=signal,
        endpoint=str(endpoint or ""),
        protocol=str(protocol or "").strip().lower() or "http/protobuf",
        headers=headers_for_signal_table(headers, table),
        transport=transport,
        timeout=timeout,
        table=table,
        auth_provider=auth_provider,
        endpoint_is_signal_specific=endpoint_is_signal_specific,
    )


def extra_signal_export_plans(
    signal: SignalName,
    destinations,
    *,
    transport: OtlpTransportConfig | None = None,
    timeout: float | None = 10,
) -> list[SignalExportPlan]:
    """Return export plans for fan-out destinations that include *signal*."""
    from pyspark_otel.config import ensure_extra_exporters_config

    plans: list[SignalExportPlan] = []
    for destination in ensure_extra_exporters_config(destinations):
        if signal not in destination.signals:
            continue
        if not destination.endpoint:
            continue
        plans.append(
            SignalExportPlan(
                signal=signal,
                endpoint=destination.endpoint,
                protocol=destination.protocol,
                headers=dict(destination.headers),
                transport=transport,
                timeout=timeout,
            )
        )
    return plans


def runtime_export_plan(
    config: OtelConfig | None,
    *,
    endpoint: str,
    protocol: str,
    headers: Mapping[str, str] | None,
    tables: Mapping[str, str] | None = None,
    transport: OtlpTransportConfig | None = None,
    timeout: float | None = None,
    extra_exporters=None,
    auth_provider: Any = None,
    endpoint_is_signal_specific: bool = False,
) -> RuntimeExportPlan:
    """Build a runtime-level export plan from resolved config and overrides."""
    resolved_tables = dict(config.tables.as_dict() if config is not None else {})
    resolved_tables.update({key: value for key, value in dict(tables or {}).items() if value})
    extras = tuple(extra_exporters if extra_exporters is not None else (config.extra_exporters if config else ()))
    return RuntimeExportPlan(
        endpoint=str(endpoint or ""),
        protocol=str(protocol or "").strip().lower() or "http/protobuf",
        headers=dict(headers or {}),
        transport=transport or (config.transport if config is not None else None),
        timeout=timeout,
        tables=resolved_tables,
        extra_exporters=extras,
        auth_provider=auth_provider,
        endpoint_is_signal_specific=endpoint_is_signal_specific,
    )
