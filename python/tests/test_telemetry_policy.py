import json
from types import SimpleNamespace

from pyspark_otel.telemetry_policy import (
    REDACTED_VALUE,
    TelemetryPolicy,
    is_sensitive_telemetry_key,
    sanitize_telemetry_attributes,
    sanitize_telemetry_value,
    telemetry_policy_from_config,
)


class _FakeConf:
    def __init__(self, values):
        self._values = values

    def get(self, key, default=""):
        return self._values.get(key, default)


def test_sensitive_key_patterns_are_redacted():
    attrs = sanitize_telemetry_attributes(
        {
            "authorization": "Bearer abc",
            "x-api-key": "api-secret",
            "cloudFiles.clientSecret": "client-secret",
            "password": "pw",
            "fs.azure.account.key.storage.dfs.core.windows.net": "account-key",
            "databricks.app.service_principal.client_id": "client-id",
        }
    )

    assert attrs["authorization"] == REDACTED_VALUE
    assert attrs["x-api-key"] == REDACTED_VALUE
    assert attrs["cloudFiles.clientSecret"] == REDACTED_VALUE
    assert attrs["password"] == REDACTED_VALUE
    assert attrs["fs.azure.account.key.storage.dfs.core.windows.net"] == REDACTED_VALUE
    assert attrs["databricks.app.service_principal.client_id"] == "client-id"


def test_sensitive_key_match_handles_camelcase_and_header_shapes():
    assert is_sensitive_telemetry_key("clientSecret")
    assert is_sensitive_telemetry_key("apiKey")
    assert is_sensitive_telemetry_key("x-api-key")
    assert is_sensitive_telemetry_key("Authorization")
    assert not is_sensitive_telemetry_key("databricks.job.task.key")


def test_sql_text_can_be_disabled_by_env(monkeypatch):
    monkeypatch.setenv("PYSPARK_OTEL_TELEMETRY_CAPTURE_SQL_TEXT", "false")

    attrs = sanitize_telemetry_attributes(
        {
            "db.query.text": "SELECT * FROM catalog.schema.orders",
            "databricks.compute.type": "serverless",
        }
    )

    assert "db.query.text" not in attrs
    assert attrs["databricks.compute.type"] == "serverless"


def test_sql_text_with_obvious_secret_assignment_is_redacted():
    attrs = sanitize_telemetry_attributes(
        {
            "db.query.text": (
                "SET spark.hadoop.fs.azure.account.key.storage = super-secret; "
                "SET token = second-secret"
            ),
        }
    )

    assert "super-secret" not in attrs["db.query.text"]
    assert "second-secret" not in attrs["db.query.text"]
    assert attrs["db.query.text"].count(REDACTED_VALUE) == 2


def test_large_structured_attribute_truncation_remains_json():
    value = {"payload": "x" * 10000}

    sanitized = sanitize_telemetry_value("spark.plan.metadata", value)
    parsed = json.loads(sanitized)

    assert parsed["_truncated"] is True
    assert parsed["preview"].startswith('{"payload":"')


def test_path_capture_can_be_disabled_by_spark_conf():
    spark = SimpleNamespace(
        conf=_FakeConf({"spark.otel.telemetry.capture.paths": "false"})
    )
    policy = telemetry_policy_from_config(spark)

    attrs = sanitize_telemetry_attributes(
        {
            "spark.read_stream.reader.path": "/mnt/raw/customer-data",
            "spark.read_stream.reader.format": "delta",
        },
        policy=policy,
    )

    assert "spark.read_stream.reader.path" not in attrs
    assert attrs["spark.read_stream.reader.format"] == "delta"


def test_url_credentials_and_sensitive_query_params_are_sanitized():
    value = (
        "https://user:password@example.com/acme/repo"
        "?sig=abc123&branch=main&clientSecret=top-secret"
    )

    sanitized = sanitize_telemetry_value("databricks.git.url", value)

    assert REDACTED_VALUE in sanitized
    assert "user:password" not in sanitized
    assert "sig=abc123" not in sanitized
    assert "clientSecret=top-secret" not in sanitized
    assert "branch=main" in sanitized


def test_explicit_policy_disables_path_without_env_or_spark():
    attrs = sanitize_telemetry_attributes(
        {"path": "/tmp/raw", "name": "reader"},
        policy=TelemetryPolicy(capture_paths=False),
    )

    assert attrs == {"name": "reader"}


def test_streaming_source_offsets_are_not_emitted_as_attributes():
    attrs = sanitize_telemetry_attributes(
        {
            "spark.streaming.source.0.start_offset": '{"orders":{"0":10}}',
            "spark.streaming.source.0.end_offset": '{"orders":{"0":15}}',
            "spark.streaming.source.0.latest_offset": '{"orders":{"0":19}}',
            "spark.streaming.source.0.num_input_rows": 5,
        }
    )

    assert attrs == {"spark.streaming.source.0.num_input_rows": 5}


def test_dynamic_observed_metric_attribute_keys_are_not_emitted():
    attrs = sanitize_telemetry_attributes(
        {
            "spark.streaming.observed.quality.freshness_ms": 42,
            "spark.streaming.observed.name": "quality",
            "spark.streaming.observed.key": "freshness_ms",
            "spark.streaming.query.name": "orders",
        }
    )

    assert attrs == {
        "spark.streaming.observed.name": "quality",
        "spark.streaming.observed.key": "freshness_ms",
        "spark.streaming.query.name": "orders",
    }
