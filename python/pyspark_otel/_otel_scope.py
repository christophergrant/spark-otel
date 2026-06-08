"""Helpers for creating OpenTelemetry instruments with this package schema."""

from __future__ import annotations

from typing import Any

from pyspark_otel._version import __version__
from pyspark_otel.telemetry_schema import TELEMETRY_SCHEMA_URL


def get_tracer_from_provider(provider: Any, name: str, version: str | None = __version__):
    """Return a tracer tagged with the pyspark-otel schema URL."""
    return _call_instrument_factory(provider.get_tracer, name, version)


def get_tracer(name: str, version: str | None = __version__):
    """Return a global tracer tagged with the pyspark-otel schema URL."""
    from opentelemetry import trace

    return _call_instrument_factory(trace.get_tracer, name, version)


def get_meter(name: str, version: str | None = __version__):
    """Return a global meter tagged with the pyspark-otel schema URL."""
    from opentelemetry import metrics

    return _call_instrument_factory(metrics.get_meter, name, version)


def get_meter_from_provider(provider: Any, name: str, version: str | None = __version__):
    """Return a meter tagged with the pyspark-otel schema URL."""
    return _call_instrument_factory(provider.get_meter, name, version)


def get_logger_from_provider(provider: Any, name: str, version: str | None = __version__):
    """Return an OTel logger tagged with the pyspark-otel schema URL."""
    return _call_instrument_factory(provider.get_logger, name, version)


def _call_instrument_factory(factory, name: str, version: str | None):
    return factory(name, version, schema_url=TELEMETRY_SCHEMA_URL)
