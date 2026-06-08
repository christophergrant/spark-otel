"""Versioned telemetry schema metadata for pyspark-otel attributes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

TELEMETRY_SCHEMA_VERSION = "0.1.0"
TELEMETRY_SCHEMA_URL = f"https://databricks.com/otel/pyspark-otel/schemas/{TELEMETRY_SCHEMA_VERSION}"

Stability = Literal["stable", "experimental", "internal"]
Cardinality = Literal["low", "medium", "high"]


@dataclass(frozen=True)
class AttributeNamespace:
    """Documented attribute namespace emitted by pyspark-otel."""

    prefix: str
    stability: Stability
    cardinality: Cardinality
    description: str


ATTRIBUTE_NAMESPACES: tuple[AttributeNamespace, ...] = (
    AttributeNamespace(
        prefix="databricks.",
        stability="stable",
        cardinality="medium",
        description="Databricks workspace, cluster, job, task, notebook, app, and pipeline identity.",
    ),
    AttributeNamespace(
        prefix="spark.",
        stability="stable",
        cardinality="medium",
        description="Spark operation, SQL, task, stage, streaming, and Connect telemetry.",
    ),
    AttributeNamespace(
        prefix="spark.connect.",
        stability="experimental",
        cardinality="medium",
        description="Spark Connect request, response, operation, and plan metric telemetry.",
    ),
    AttributeNamespace(
        prefix="spark.streaming.",
        stability="experimental",
        cardinality="high",
        description="Structured Streaming query, source, state, and progress telemetry.",
    ),
    AttributeNamespace(
        prefix="delta.",
        stability="experimental",
        cardinality="low",
        description="Delta Lake Python API operation metadata.",
    ),
    AttributeNamespace(
        prefix="sdp.",
        stability="experimental",
        cardinality="medium",
        description="Databricks SDP pipeline update, flow, expectation, and heartbeat telemetry.",
    ),
    AttributeNamespace(
        prefix="db.query.",
        stability="stable",
        cardinality="high",
        description="Database query attributes following OpenTelemetry semantic convention shape.",
    ),
    AttributeNamespace(
        prefix="error.",
        stability="stable",
        cardinality="low",
        description="Low-cardinality error classification attributes.",
    ),
)

_NAMESPACE_BY_PREFIX = {namespace.prefix: namespace for namespace in ATTRIBUTE_NAMESPACES}

HIGH_CARDINALITY_ATTRIBUTES = frozenset(
    {
        "db.query.text",
        "spark.plan.literal_fingerprint",
        "spark.read_stream.reader.path",
        "spark.streaming.source.start.offset",
        "spark.streaming.source.end.offset",
        "spark.streaming.source.latest.offset",
    }
)


def schema_url() -> str:
    """Return the schema URL used for pyspark-otel telemetry."""
    return TELEMETRY_SCHEMA_URL


def namespace_for_attribute(name: str) -> AttributeNamespace | None:
    """Return the most specific documented namespace for *name*, if any."""
    key = str(name or "").strip()
    matches = [
        namespace
        for namespace in ATTRIBUTE_NAMESPACES
        if key == namespace.prefix.rstrip(".") or key.startswith(namespace.prefix)
    ]
    if not matches:
        return None
    return max(matches, key=lambda namespace: len(namespace.prefix))


def is_known_attribute(name: str) -> bool:
    """Return True when *name* belongs to a documented pyspark-otel namespace."""
    return namespace_for_attribute(name) is not None


def attribute_stability(name: str) -> Stability | None:
    """Return the stability tier for *name*."""
    namespace = namespace_for_attribute(name)
    return namespace.stability if namespace is not None else None


def attribute_cardinality(name: str) -> Cardinality | None:
    """Return the default cardinality tier for *name*."""
    if name in HIGH_CARDINALITY_ATTRIBUTES:
        return "high"
    namespace = namespace_for_attribute(name)
    return namespace.cardinality if namespace is not None else None


def requires_attribute_review(name: str) -> bool:
    """Return whether adding or emitting *name* should trigger explicit review."""
    return not is_known_attribute(name) or attribute_cardinality(name) == "high"
