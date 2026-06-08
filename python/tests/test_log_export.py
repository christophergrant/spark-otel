"""Tests for pyspark_otel.log_export — OTLP log bridge."""

from unittest.mock import MagicMock, patch

from pyspark_otel._export_common import (
    resolve_auth_headers as _resolve_auth_headers,
)
from pyspark_otel._export_common import (
    resolve_entrypoint_config as _resolve_entrypoint_config,
)
from pyspark_otel._export_common import (
    resolve_headers_and_service as _resolve_headers_and_service,
)
from pyspark_otel._export_common import (
    resolve_standalone_export_setup as _resolve_standalone_export_setup,
)
from pyspark_otel.config import OtelAuthConfig, OtelConfig

WORKSPACE_HOST = "https://workspace.cloud.databricks.com"
WORKSPACE_OTLP_ENDPOINT = f"{WORKSPACE_HOST}/api/2.0/otel"
EXTERNAL_OTLP_ENDPOINT = "https://collector.example.com/otel"


def _spark_with_workspace_auth(token: str | None = None):
    spark = MagicMock()
    values = {"spark.databricks.workspaceUrl": WORKSPACE_HOST}

    def _get(key):
        if key in values:
            return values[key]
        raise Exception("not set")

    spark.conf.get.side_effect = _get
    if token is not None:
        spark.client._builder._config.authenticate.return_value = {"Authorization": f"Bearer {token}"}
    return spark


class TestEntrypointConfigNormalization:
    def test_explicit_config_endpoint_is_preserved(self):
        cfg = OtelConfig(endpoint="https://collector:4318")
        resolved = _resolve_entrypoint_config(
            None,
            cfg,
            signal="logs",
            table="otel_logs",
            endpoint="",
            service_name="spark",
            create_tables=False,
        )

        assert resolved is not cfg
        assert resolved.endpoint == "https://collector:4318"

    def test_standalone_setup_uses_resolved_config_values(self):
        cfg = OtelConfig(endpoint="https://example.com/otel", protocol="grpc", service_name="svc")
        setup = _resolve_standalone_export_setup(
            None,
            cfg,
            signal="logs",
            service_name="default",
        )

        assert setup.endpoint == "https://example.com/otel"
        assert setup.protocol == "grpc"
        assert setup.service_name == "svc"


class TestResolveHeadersAndService:
    def test_from_config(self):
        cfg = OtelConfig(
            service_name="my-svc",
            headers={"x-custom": "val"},
            tables=MagicMock(logs="cat.sch.logs"),
        )
        headers, svc = _resolve_headers_and_service(None, cfg, "", "default", signal="logs")
        assert svc == "my-svc"
        assert headers["x-custom"] == "val"
        assert headers["X-Databricks-UC-Table-Name"] == "cat.sch.logs"

    def test_from_spark_conf(self):
        vals = {
            "spark.otel.service.name": "conf-svc",
            "spark.otel.exporter.otlp.headers": "k1=v1,k2=v2",
            "spark.otel.databricks.logs.table": "cat.sch.logs",
        }
        spark = MagicMock()

        def _get(k):
            if k in vals:
                return vals[k]
            raise Exception("not set")

        spark.conf.get.side_effect = _get
        headers, svc = _resolve_headers_and_service(spark, None, "", "default", signal="logs")
        assert svc == "conf-svc"
        assert headers["k1"] == "v1"
        assert headers["X-Databricks-UC-Table-Name"] == "cat.sch.logs"


class TestResolveAuthHeaders:
    def test_bearer_explicit(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="bearer", token="tok123"))
        h = _resolve_auth_headers(None, cfg, "https://x")
        assert h == {"Authorization": "Bearer tok123"}

    def test_empty_mode_with_token(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="", token="auto-tok"))
        h = _resolve_auth_headers(None, cfg, "https://x")
        assert h == {"Authorization": "Bearer auto-tok"}

    def test_auto_mode_with_token(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="auto", token="abc"))
        h = _resolve_auth_headers(None, cfg, "https://x")
        assert h == {"Authorization": "Bearer abc"}

    def test_auto_mode_with_oauth(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="auto", client_id="cid", client_secret="csec"))
        with patch("pyspark_otel._export_common.acquire_oauth_token_with_expiry", return_value=("oauth-tok", 3600)):
            h = _resolve_auth_headers(None, cfg, "https://x")
        assert h == {"Authorization": "Bearer oauth-tok"}

    def test_auto_mode_prefers_oauth_over_static_token(self):
        cfg = OtelConfig(
            auth=OtelAuthConfig(
                mode="auto",
                token="static-token",
                client_id="cid",
                client_secret="csec",
            )
        )
        with patch("pyspark_otel._export_common.acquire_oauth_token_with_expiry", return_value=("oauth-tok", 3600)):
            h = _resolve_auth_headers(None, cfg, "https://x")
        assert h == {"Authorization": "Bearer oauth-tok"}

    def test_auto_mode_with_basic(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="", basic_username="u", basic_password="p"))
        h = _resolve_auth_headers(None, cfg, "https://x")
        assert "Authorization" in h
        assert h["Authorization"].startswith("Basic ")

    def test_basic_explicit(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="basic", basic_username="u", basic_password="p"))
        h = _resolve_auth_headers(None, cfg, "https://x")
        assert h["Authorization"].startswith("Basic ")

    def test_none_mode(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="none"))
        h = _resolve_auth_headers(None, cfg, "https://x")
        assert h == {}

    def test_custom_mode(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="custom", headers={"X-Api-Key": "abc"}))
        h = _resolve_auth_headers(None, cfg, "https://x")
        assert h == {"X-Api-Key": "abc"}

    def test_native_falls_through_to_session(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="native"))
        spark = _spark_with_workspace_auth("session-tok")
        with patch("pyspark_otel._export_common.sdk_auth_headers", return_value={}):
            h = _resolve_auth_headers(spark, cfg, WORKSPACE_OTLP_ENDPOINT)
        assert h == {"Authorization": "Bearer session-tok"}

    def test_no_auth_config_uses_session(self):
        spark = _spark_with_workspace_auth("from-session")
        h = _resolve_auth_headers(spark, None, WORKSPACE_OTLP_ENDPOINT)
        assert h == {"Authorization": "Bearer from-session"}

    def test_no_session_no_config_returns_empty(self):
        with patch("pyspark_otel._export_common.sdk_auth_headers", return_value={}):
            h = _resolve_auth_headers(None, None, "https://x")
            assert h == {}

    def test_native_mode_uses_runtime_bearer_token_when_sdk_auth_missing(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="native"))
        with patch(
            "pyspark_otel._export_common.detect_runtime_workspace_host",
            return_value=WORKSPACE_HOST,
        ):
            with patch("pyspark_otel._export_common.sdk_auth_headers", return_value={}):
                with patch("pyspark_otel._export_common.detect_runtime_bearer_token", return_value="runtime-tok"):
                    h = _resolve_auth_headers(None, cfg, WORKSPACE_OTLP_ENDPOINT)
        assert h == {"Authorization": "Bearer runtime-tok"}

    def test_no_auth_config_uses_runtime_bearer_token_when_session_auth_missing(self):
        spark = _spark_with_workspace_auth()
        spark.client._builder._config.authenticate.return_value = {}
        with patch("pyspark_otel._export_common.sdk_auth_headers", return_value={}):
            with patch("pyspark_otel._export_common.detect_runtime_bearer_token", return_value="runtime-tok"):
                h = _resolve_auth_headers(spark, None, WORKSPACE_OTLP_ENDPOINT)
        assert h == {"Authorization": "Bearer runtime-tok"}

    def test_native_auth_skips_session_for_external_endpoint(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="native"))
        spark = _spark_with_workspace_auth("session-tok")
        h = _resolve_auth_headers(spark, cfg, EXTERNAL_OTLP_ENDPOINT)
        assert h == {}

    def test_native_auth_skips_runtime_token_for_external_endpoint(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="native"))
        with patch(
            "pyspark_otel._export_common.detect_runtime_workspace_host",
            return_value=WORKSPACE_HOST,
        ):
            with patch(
                "pyspark_otel._export_common.detect_runtime_bearer_token",
                return_value="runtime-tok",
            ) as token_getter:
                h = _resolve_auth_headers(None, cfg, EXTERNAL_OTLP_ENDPOINT)
        assert h == {}
        token_getter.assert_not_called()

    def test_profile_native_auth_skips_external_endpoint(self):
        cfg = OtelConfig(profile="DEFAULT")
        with patch(
            "pyspark_otel.config.databricks_sdk_host",
            return_value=WORKSPACE_HOST,
        ):
            with patch("pyspark_otel._export_common.sdk_auth_headers") as sdk_auth:
                h = _resolve_auth_headers(None, cfg, EXTERNAL_OTLP_ENDPOINT)
        assert h == {}
        sdk_auth.assert_not_called()

    def test_explicit_oauth_does_not_fall_back_to_session_auth(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="oauth", client_id="cid", client_secret="csec"))
        spark = MagicMock()
        spark.client._builder._config.authenticate.return_value = {"Authorization": "Bearer from-session"}
        with patch("pyspark_otel._export_common.acquire_oauth_token_with_expiry", return_value=(None, 0)):
            h = _resolve_auth_headers(spark, cfg, "https://x")
        assert h == {}

    def test_explicit_bearer_does_not_fall_back_to_session_auth(self):
        cfg = OtelConfig(auth=OtelAuthConfig(mode="bearer"))
        spark = MagicMock()
        spark.client._builder._config.authenticate.return_value = {"Authorization": "Bearer from-session"}
        h = _resolve_auth_headers(spark, cfg, "https://x")
        assert h == {}
