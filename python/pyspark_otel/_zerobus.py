"""Databricks Zerobus request metadata."""

from __future__ import annotations

from collections.abc import Mapping

from pyspark_otel._version import __version__

X_ZEROBUS_SDK_HEADER = "x-zerobus-sdk"
ZERO_BUS_PRODUCER_ID_HEADER = "x-zerobus-producer-id"
ZERO_BUS_TELEMETRY_SDK_NAME = "zerobus-sdk-python-sparkotel"


def zerobus_sdk_header_value() -> str:
    return f"{ZERO_BUS_TELEMETRY_SDK_NAME}/{__version__}"


def zerobus_telemetry_sdk_name() -> str:
    return ZERO_BUS_TELEMETRY_SDK_NAME


def zerobus_resource_attributes() -> dict[str, str]:
    return {"telemetry.sdk.name": zerobus_telemetry_sdk_name()}


def zerobus_producer_id_value() -> str:
    return "spark-otel"


def with_zerobus_attribution_headers(headers: Mapping[str, str] | None = None) -> dict[str, str]:
    source_key = X_ZEROBUS_SDK_HEADER.lower()
    producer_key = ZERO_BUS_PRODUCER_ID_HEADER.lower()
    source_value = None
    producer_value = None
    resolved = {}
    for key, value in dict(headers or {}).items():
        lower_key = key.lower()
        if lower_key == source_key:
            source_value = value
            continue
        if lower_key == producer_key:
            producer_value = value
            continue
        resolved[key] = value

    resolved[X_ZEROBUS_SDK_HEADER] = zerobus_sdk_header_value() if source_value is None else source_value
    resolved[ZERO_BUS_PRODUCER_ID_HEADER] = zerobus_producer_id_value() if producer_value is None else producer_value
    return resolved
