"""OpenTelemetry Resource construction for SDK exporters."""

from __future__ import annotations

import threading
import weakref
from typing import Any

_cache_lock = threading.Lock()
_weak_detected_attrs_cache: weakref.WeakKeyDictionary[Any, dict[str, Any]] = weakref.WeakKeyDictionary()
_id_detected_attrs_cache: dict[int, tuple[Any, dict[str, Any]]] = {}


def build_resource(
    spark_session,
    service_name: str,
    extra_attrs: dict[str, Any] | None = None,
):
    """Build an OTel Resource with Databricks and caller-provided attributes."""
    from opentelemetry.sdk.resources import Resource

    from pyspark_otel._resource_detector import _set_inferred_surface
    from pyspark_otel._zerobus import zerobus_resource_attributes
    from pyspark_otel.telemetry_schema import TELEMETRY_SCHEMA_URL

    resource_attrs = _detected_resource_attrs(spark_session)
    resource_attrs.update(zerobus_resource_attributes())
    if extra_attrs:
        resource_attrs.update(extra_attrs)
    _set_inferred_surface(resource_attrs, spark_session)
    resource_attrs["service.name"] = service_name
    try:
        return Resource.create(resource_attrs, schema_url=TELEMETRY_SCHEMA_URL)
    except TypeError:
        return Resource.create(resource_attrs)


def _detected_resource_attrs(spark_session) -> dict[str, Any]:
    """Return detected attrs, caching the expensive runtime probe per SparkSession."""
    from pyspark_otel.resource import DatabricksResourceDetector

    if spark_session is None:
        return dict(DatabricksResourceDetector(None).detect_attributes())

    with _cache_lock:
        try:
            cached = _weak_detected_attrs_cache.get(spark_session)
        except TypeError:
            cached_entry = _id_detected_attrs_cache.get(id(spark_session))
            cached = cached_entry[1] if cached_entry and cached_entry[0] is spark_session else None
        if cached is not None:
            return dict(cached)

    attrs = dict(DatabricksResourceDetector(spark_session).detect_attributes())

    with _cache_lock:
        try:
            _weak_detected_attrs_cache[spark_session] = attrs
        except TypeError:
            _id_detected_attrs_cache[id(spark_session)] = (spark_session, attrs)

    return dict(attrs)


def _clear_resource_cache_for_tests() -> None:
    with _cache_lock:
        _weak_detected_attrs_cache.clear()
        _id_detected_attrs_cache.clear()
