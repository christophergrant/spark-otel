"""Tests for telemetry schema metadata."""

from pyspark_otel.telemetry_schema import (
    ATTRIBUTE_NAMESPACES,
    TELEMETRY_SCHEMA_URL,
    TELEMETRY_SCHEMA_VERSION,
    attribute_cardinality,
    attribute_stability,
    is_known_attribute,
    namespace_for_attribute,
    requires_attribute_review,
)


def test_schema_url_is_versioned():
    assert TELEMETRY_SCHEMA_VERSION.count(".") == 2
    assert TELEMETRY_SCHEMA_URL.endswith(f"/{TELEMETRY_SCHEMA_VERSION}")


def test_core_namespaces_are_documented():
    prefixes = {namespace.prefix for namespace in ATTRIBUTE_NAMESPACES}

    assert {
        "databricks.",
        "spark.",
        "spark.connect.",
        "spark.streaming.",
        "delta.",
        "sdp.",
        "db.query.",
    }.issubset(prefixes)
    assert "otel." not in prefixes


def test_namespace_lookup_prefers_most_specific_prefix():
    namespace = namespace_for_attribute("spark.connect.operation_id")

    assert namespace is not None
    assert namespace.prefix == "spark.connect."
    assert attribute_stability("spark.connect.operation_id") == "experimental"


def test_high_cardinality_attributes_require_review():
    assert attribute_cardinality("db.query.text") == "high"
    assert requires_attribute_review("db.query.text") is True
    assert requires_attribute_review("unknown.dynamic") is True
    assert requires_attribute_review("delta.operation") is False


def test_known_attributes_cover_current_public_prefixes():
    for attr in (
        "databricks.job.run.id",
        "spark.sql",
        "spark.streaming.query.id",
        "delta.operation",
        "sdp.pipeline.id",
    ):
        assert is_known_attribute(attr)
