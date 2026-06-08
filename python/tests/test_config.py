import importlib
import urllib.error
from unittest.mock import MagicMock

import pytest

import pyspark_otel.validation as validation_mod
from pyspark_otel.config import (
    DatabricksTables,
    OtelAuthConfig,
    OtelConfig,
    OtelHandle,
    OtlpExporterDestination,
    OtlpTransportConfig,
    ResolvedAuthSettings,
    ResolvedRuntimeConfig,
    databricks_sdk_host,
    parse_otlp_headers,
)
from pyspark_otel.runtime_config import resolve_config, resolve_config_report, resolve_runtime_otlp_signal_transport
from pyspark_otel.validation import validate_config
from tests.fakes import FakeSparkSession


class _DummyResponse:
    def __init__(self, code=200):
        self._code = code

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def getcode(self):
        return self._code


class _DummyRequestsResponse:
    def __init__(self, status_code=200):
        self.status_code = status_code


class _FakeAuthProvider:
    def __init__(self, *args, **kwargs):
        self._headers = dict(kwargs.get("static_headers") or {})

    def headers(self):
        return dict(self._headers)


class _FakeGrpcChannel:
    def __init__(self, captured=None):
        self._captured = captured

    def close(self):
        if self._captured is not None:
            self._captured["closed"] = True


def _install_grpc_trace_stub(monkeypatch, captured):
    class _FakeReady:
        def result(self, timeout=5):
            captured["ready_timeout"] = timeout
            return None

    class _FakeStub:
        def __init__(self, channel):
            captured["channel"] = channel

        def Export(self, request, metadata=None, timeout=10):
            captured["request"] = request
            captured["metadata"] = list(metadata or [])
            captured["timeout"] = timeout
            return object()

    monkeypatch.setattr("grpc.channel_ready_future", lambda channel: _FakeReady())
    monkeypatch.setattr(
        "opentelemetry.proto.collector.trace.v1.trace_service_pb2_grpc.TraceServiceStub",
        _FakeStub,
    )


def _spark_conf(values=None):
    return FakeSparkSession(values)


def _capture_urlopen(monkeypatch, *, code=200):
    requests = []

    def fake_urlopen(request, timeout=10):
        requests.append(request)
        return _DummyResponse(code)

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)
    return requests


def test_for_otel_endpoint_builds_explicit_endpoint_config():
    cfg = OtelConfig.for_otel_endpoint(
        endpoint="https://collector.example.com",
        service_name="spark-app",
        auth=OtelAuthConfig(mode="bearer", token="abc123"),
        traces_table="obs.telemetry.traces",
    )
    assert cfg.endpoint == "https://collector.example.com"
    assert cfg.service_name == "spark-app"
    assert cfg.auth.mode == "bearer"
    assert cfg.auth.token == "abc123"
    assert cfg.tables.traces == "obs.telemetry.traces"


def test_auth_config_copies_and_cleans_headers():
    headers = {"X-Token": "abc", "empty": ""}
    cfg = OtelAuthConfig(mode="custom", headers=headers)
    headers["X-Token"] = "changed"

    assert cfg.headers == {"X-Token": "abc"}


def test_databricks_tables_from_catalog_schema_rejects_empty_parts():
    with pytest.raises(ValueError, match="Invalid traces table"):
        DatabricksTables.from_catalog_schema("", "schema")


def test_parse_otlp_headers_url_decodes_values():
    assert parse_otlp_headers("x-api-key=a%2Cb,x-space=hello%20world") == {
        "x-api-key": "a,b",
        "x-space": "hello world",
    }


def test_protocol_accepts_http_protobuf():
    cfg = OtelConfig(protocol="http/protobuf")
    assert cfg.protocol == "http/protobuf"


def test_protocol_rejects_http_shorthand():
    with pytest.raises(ValueError, match="Unsupported OTLP protocol"):
        OtelConfig(protocol="http")


def test_resolve_config_report_records_source_precedence(monkeypatch):
    monkeypatch.setenv("PYSPARK_OTEL_SERVICE_NAME", "env-service")
    spark = _spark_conf(
        {
            "spark.otel.exporter.otlp.endpoint": "https://collector.example.com",
            "spark.otel.databricks.destination": "main.otel",
        }
    )

    report = resolve_config_report(spark)

    assert report.config.endpoint == "https://collector.example.com"
    assert report.config.service_name == "env-service"
    assert report.config.tables.traces == "main.otel.otel_spans"
    assert report.sources["endpoint"] == "spark_conf"
    assert report.sources["service_name"] == "environment"
    assert report.sources["tables"] == "spark_conf"
    assert report.as_dict()["precedence"][0] == "explicit_config"


def test_auto_validate_reraises_unexpected_validation_errors_when_strict(monkeypatch):
    def fail_validation(*_args, **_kwargs):
        raise RuntimeError("validation transport broke")

    monkeypatch.setattr(validation_mod, "validate_config", fail_validation)
    handle = OtelHandle(None, OtelConfig(), name="strict-test")

    with pytest.raises(RuntimeError, match="validation transport broke"):
        handle._auto_validate(raise_on_error=True)


def test_auto_validate_logs_unexpected_validation_errors_when_not_strict(monkeypatch, caplog):
    def fail_validation(*_args, **_kwargs):
        raise RuntimeError("validation transport broke")

    monkeypatch.setattr(validation_mod, "validate_config", fail_validation)
    handle = OtelHandle(None, OtelConfig(), name="best-effort-test")

    with caplog.at_level("DEBUG", logger="pyspark.otel"):
        handle._auto_validate(raise_on_error=False)

    assert "best-effort-test: validation skipped: validation transport broke" in caplog.text


@pytest.mark.parametrize("validation", [True, False, "true", "strict"])
def test_handle_validate_rejects_non_string_and_legacy_validation_modes(validation, monkeypatch):
    validate_config = MagicMock()
    monkeypatch.setattr(validation_mod, "validate_config", validate_config)
    handle = OtelHandle(None, OtelConfig(), name="validate-test")

    with pytest.raises((TypeError, ValueError), match="validation must be one of"):
        handle.validate(validation=validation)

    validate_config.assert_not_called()


def test_handle_validate_treats_none_as_off(monkeypatch):
    validate_config = MagicMock()
    monkeypatch.setattr(validation_mod, "validate_config", validate_config)
    handle = OtelHandle(None, OtelConfig(), name="validate-test")

    handle.validate(validation=None)

    validate_config.assert_called_once()


def test_validate_config_checks_auth_after_trace_plan_headers(monkeypatch):
    from pyspark_otel._export_plan import SignalExportPlan

    def strip_auth_from_plan(signal, *, endpoint, protocol, table="", transport=None, timeout=None, **_kwargs):
        return SignalExportPlan(
            signal=signal,
            endpoint=endpoint,
            protocol=protocol,
            headers={},
            transport=transport,
            timeout=timeout,
            table=table,
        )

    monkeypatch.setattr("pyspark_otel._export_plan.primary_signal_export_plan", strip_auth_from_plan)
    monkeypatch.setattr(
        "urllib.request.urlopen",
        lambda *_args, **_kwargs: pytest.fail("endpoint probe should not run without auth headers"),
    )

    result = validate_config(
        config=OtelConfig.for_otel_endpoint(
            endpoint="https://collector.example.com/otel",
            auth=OtelAuthConfig(mode="bearer", token="secret-token"),
            traces_table="main.otel.otel_spans",
        )
    )

    assert result.auth_ok is False
    assert result.endpoint_ok is False
    assert any("export plan produced no Authorization header" in error for error in result.errors)


def test_handle_close_invokes_callback_once_and_supports_context_manager():
    calls = []
    handle = OtelHandle(None, OtelConfig(), close_callback=lambda: calls.append("closed"))

    with handle as entered:
        assert entered is handle
        assert handle.closed is False

    assert handle.closed is True
    assert calls == ["closed"]
    handle.close()
    handle.shutdown()
    assert calls == ["closed"]


def test_resolve_config_preserves_generic_otlp_headers_with_precedence(monkeypatch):
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_HEADERS", "x-base=base,x-shared=base")
    monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_HEADERS", "x-pyspark=pyspark,x-shared=pyspark")

    spark = _spark_conf({"spark.otel.exporter.otlp.headers": "x-spark=spark,x-shared=spark"})

    resolved = resolve_config(
        spark,
        config=OtelConfig(
            endpoint="https://collector.example.com/api/2.0/otel",
            headers={"x-explicit": "explicit", "x-shared": "explicit"},
        ),
    )

    assert resolved.headers == {
        "x-base": "base",
        "x-pyspark": "pyspark",
        "x-spark": "spark",
        "x-explicit": "explicit",
        "x-shared": "explicit",
    }


def test_resolve_config_raises_table_creation_failure_when_validation_raises(monkeypatch):
    import pyspark_otel.tables as tables_mod

    spark = _spark_conf()

    def fail_create(*_args, **_kwargs):
        raise RuntimeError("ddl denied")

    monkeypatch.setattr(tables_mod, "ensure_table", fail_create)

    with pytest.raises(RuntimeError, match="ddl denied"):
        resolve_config(spark, destination="main.otel", raise_on_error=True)


def test_resolve_config_swallows_table_creation_failure_by_default(monkeypatch):
    import pyspark_otel.tables as tables_mod

    spark = _spark_conf()
    monkeypatch.setattr(
        tables_mod,
        "ensure_table",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("ddl denied")),
    )

    resolved = resolve_config(spark, destination="main.otel")

    assert resolved.tables.traces == "main.otel.otel_spans"


def test_resolve_config_reads_endpoint_and_protocol_from_env(monkeypatch):
    monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector.example.com")
    monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")

    resolved = resolve_config()

    assert resolved.endpoint == "https://collector.example.com"
    assert resolved.protocol == "grpc"


def test_resolve_config_does_not_probe_workspace_when_endpoint_is_explicit(monkeypatch):
    def fail_workspace_probe(*args, **kwargs):
        raise AssertionError("workspace metadata should not be probed")

    monkeypatch.setattr("pyspark_otel._export_auth.detect_runtime_workspace_host", fail_workspace_probe)
    monkeypatch.setattr("pyspark_otel.runtime_config.databricks_sdk_host", fail_workspace_probe)

    resolved = resolve_config(endpoint="https://collector.example.com")

    assert resolved.endpoint == "https://collector.example.com"


def test_resolve_config_reads_profile_from_env_and_derives_workspace_endpoint(monkeypatch):
    monkeypatch.setenv("PYSPARK_OTEL_DATABRICKS_PROFILE", "DEFAULT")
    monkeypatch.setattr(
        "pyspark_otel.runtime_config.databricks_sdk_host",
        lambda profile: "https://profile-workspace.cloud.databricks.com" if profile == "DEFAULT" else "",
    )

    resolved = resolve_config()

    assert resolved.profile == "DEFAULT"
    assert resolved.endpoint == "https://profile-workspace.cloud.databricks.com/api/2.0/otel"


def test_resolve_config_reads_explicit_profile_and_derives_workspace_endpoint(monkeypatch):
    monkeypatch.setattr(
        "pyspark_otel.runtime_config.databricks_sdk_host",
        lambda profile: "https://profile-workspace.cloud.databricks.com" if profile == "DEFAULT" else "",
    )

    resolved = resolve_config(profile="DEFAULT")

    assert resolved.profile == "DEFAULT"
    assert resolved.endpoint == "https://profile-workspace.cloud.databricks.com/api/2.0/otel"


def test_resolve_config_derives_endpoint_from_spark_workspace_url():
    spark = _spark_conf(
        {"spark.databricks.workspaceUrl": "https://serverless-workspace.cloud.databricks.com"}
    )

    resolved = resolve_config(spark, destination="my_catalog.otel")

    assert resolved.endpoint == "https://serverless-workspace.cloud.databricks.com/api/2.0/otel"
    assert resolved.tables.traces == "my_catalog.otel.otel_spans"
    assert resolved.tables.logs == "my_catalog.otel.otel_logs"
    assert resolved.tables.metrics == "my_catalog.otel.otel_metrics"


def test_resolve_config_derives_tables_from_databricks_destination():
    spark = _spark_conf(
        {
            "spark.databricks.workspaceUrl": "https://classic-workspace.cloud.databricks.com",
            "spark.otel.databricks.destination": "my_catalog.otel",
        }
    )

    resolved = resolve_config(spark)

    assert resolved.endpoint == "https://classic-workspace.cloud.databricks.com/api/2.0/otel"
    assert resolved.tables.traces == "my_catalog.otel.otel_spans"
    assert resolved.tables.logs == "my_catalog.otel.otel_logs"
    assert resolved.tables.metrics == "my_catalog.otel.otel_metrics"


def test_resolve_config_destination_shorthand_filters_tables_by_signals(monkeypatch):
    import pyspark_otel.tables as tables_mod

    spark = _spark_conf()
    created = []
    monkeypatch.setattr(
        tables_mod,
        "ensure_table",
        lambda _spark, catalog, schema, table, signal: created.append((catalog, schema, table, signal)),
    )

    resolved = resolve_config(
        spark,
        destination="my_catalog.otel",
        signals=("traces", "metrics"),
    )

    assert resolved.tables.traces == "my_catalog.otel.otel_spans"
    assert resolved.tables.logs == ""
    assert resolved.tables.metrics == "my_catalog.otel.otel_metrics"
    assert created == [
        ("my_catalog", "otel", "otel_spans", "traces"),
        ("my_catalog", "otel", "otel_metrics", "metrics"),
    ]


def test_resolve_config_rejects_three_part_destination():
    with pytest.raises(ValueError, match="destination must be catalog.schema"):
        resolve_config(destination="my_catalog.otel.custom_spans")


def test_resolve_config_prefers_explicit_tables_over_destination():
    spark = _spark_conf(
        {
            "spark.databricks.workspaceUrl": "https://classic-workspace.cloud.databricks.com",
            "spark.otel.databricks.destination": "my_catalog.otel",
        }
    )

    resolved = resolve_config(
        spark,
        traces_table="custom_traces",
        logs_table="custom_logs",
        metrics_table="custom_metrics",
    )

    assert resolved.tables.traces == "my_catalog.otel.custom_traces"
    assert resolved.tables.logs == "my_catalog.otel.custom_logs"
    assert resolved.tables.metrics == "my_catalog.otel.custom_metrics"


def test_resolve_config_prefers_env_tables_over_destination_defaults(monkeypatch):
    monkeypatch.setenv("PYSPARK_OTEL_DATABRICKS_TRACES_TABLE", "other.schema.env_spans")
    spark = _spark_conf(
        {
            "spark.databricks.workspaceUrl": "https://classic-workspace.cloud.databricks.com",
            "spark.otel.databricks.destination": "my_catalog.otel",
        }
    )

    resolved = resolve_config(spark)

    assert resolved.tables.traces == "other.schema.env_spans"
    assert resolved.tables.logs == "my_catalog.otel.otel_logs"
    assert resolved.tables.metrics == "my_catalog.otel.otel_metrics"


def test_resolve_config_reads_service_name_and_auth_from_pyspark_env(monkeypatch):
    monkeypatch.setenv("PYSPARK_OTEL_SERVICE_NAME", "svc-from-env")
    monkeypatch.setenv("PYSPARK_OTEL_AUTH_CLIENT_ID", "cid")
    monkeypatch.setenv("PYSPARK_OTEL_AUTH_CLIENT_SECRET", "csec")
    monkeypatch.setenv("PYSPARK_OTEL_AUTH_HEADERS", "x-auth=env")

    resolved = resolve_config()

    assert resolved.service_name == "svc-from-env"
    assert resolved.auth.client_id == "cid"
    assert resolved.auth.client_secret == "csec"
    assert resolved.auth.headers == {"x-auth": "env"}


def test_resolve_config_preserves_env_only_auth_scopes(monkeypatch):
    monkeypatch.setenv("PYSPARK_OTEL_AUTH_SCOPES", "sql offline_access")

    resolved = resolve_config()

    assert resolved.auth.scopes == "sql offline_access"


def test_resolved_runtime_config_to_otel_config_preserves_auth_headers():
    resolved = ResolvedRuntimeConfig(
        endpoint="https://collector.example.com",
        headers={"x-otlp": "generic"},
        extra_exporters=(
            OtlpExporterDestination(
                endpoint="https://collector-fanout.example.com:443",
                headers={"x-api-key": "abc"},
                signals=("traces",),
            ),
        ),
        auth=ResolvedAuthSettings(
            mode="custom",
            headers={"x-auth": "secret"},
        ),
    )

    config = resolved.to_otel_config()

    assert config.headers == {"x-otlp": "generic"}
    assert config.auth.mode == "custom"
    assert config.auth.headers == {"x-auth": "secret"}
    assert config.extra_exporters[0].endpoint == "https://collector-fanout.example.com:443"
    assert config.extra_exporters[0].signals == ("traces",)


def test_config_repr_redacts_secret_values():
    config = OtelConfig(
        endpoint="https://collector.example.com",
        headers={"Authorization": "secret-header"},
        auth=OtelAuthConfig(
            mode="oauth",
            client_id="client-id",
            client_secret="secret-client",
            token="secret-token",
            basic_username="user",
            basic_password="secret-password",
            headers={"x-api-key": "secret-auth-header"},
        ),
        extra_exporters=(
            OtlpExporterDestination(
                endpoint="https://collector-fanout.example.com",
                headers={"x-api-key": "secret-fanout"},
            ),
        ),
    )

    rendered = repr(config)

    for secret in (
        "secret-header",
        "secret-client",
        "secret-token",
        "secret-password",
        "secret-auth-header",
        "secret-fanout",
    ):
        assert secret not in rendered


def test_resolved_runtime_fingerprint_redacts_secret_values_but_detects_changes():
    base = ResolvedRuntimeConfig(
        endpoint="https://collector.example.com",
        headers={"Authorization": "secret-header"},
        extra_exporters=(
            OtlpExporterDestination(
                endpoint="https://collector-fanout.example.com",
                headers={"x-api-key": "secret-fanout"},
            ),
        ),
        auth=ResolvedAuthSettings(
            mode="oauth",
            client_id="client-id",
            client_secret="secret-client",
            token="secret-token",
            basic_username="user",
            basic_password="secret-password",
            headers={"x-auth": "secret-auth-header"},
        ),
    )
    changed = ResolvedRuntimeConfig(
        endpoint="https://collector.example.com",
        headers={"Authorization": "different-secret-header"},
        auth=ResolvedAuthSettings(mode="oauth", client_id="client-id", client_secret="different-secret"),
    )

    rendered = repr(base.fingerprint())

    for secret in (
        "secret-header",
        "secret-client",
        "secret-token",
        "secret-password",
        "secret-auth-header",
        "secret-fanout",
    ):
        assert secret not in rendered
    assert base.fingerprint() != changed.fingerprint()


def test_secret_fingerprint_uses_process_local_salt():
    import pyspark_otel._config_utils as config_utils

    first = config_utils.secret_fingerprint("client-secret")
    reloaded = importlib.reload(config_utils)

    try:
        assert reloaded.secret_fingerprint("client-secret") != first
    finally:
        importlib.reload(config_utils)


def test_resolve_config_reads_fanout_exporter_from_spark_conf():
    spark = _spark_conf(
        {
            "spark.otel.exporter.otlp.endpoint": "https://workspace.cloud.databricks.com/api/2.0/otel",
            "spark.otel.exporter.otlp.fanout.endpoint": "https://collector-fanout.example.com:443",
            "spark.otel.exporter.otlp.fanout.protocol": "http/protobuf",
            "spark.otel.exporter.otlp.fanout.headers": "x-api-key=abc,x-tenant=gran",
            "spark.otel.exporter.otlp.fanout.signals": "traces,logs",
        }
    )

    resolved = resolve_config(spark, destination="my_catalog.otel")

    assert len(resolved.extra_exporters) == 1
    exporter = resolved.extra_exporters[0]
    assert exporter.endpoint == "https://collector-fanout.example.com:443"
    assert exporter.protocol == "http/protobuf"
    assert exporter.headers == {"x-api-key": "abc", "x-tenant": "gran"}
    assert exporter.signals == ("traces", "logs")


def test_otlp_transport_rejects_client_key_without_certificate():
    with pytest.raises(ValueError, match="client_key_file requires client_certificate_file"):
        OtlpTransportConfig(client_key_file="/tmp/client.key")


def test_resolve_config_reads_transport_from_env(monkeypatch):
    monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_COMPRESSION", "gzip")
    monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_CERTIFICATE", "/tmp/ca.pem")
    monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_CLIENT_KEY", "/tmp/client.key")
    monkeypatch.setenv(
        "PYSPARK_OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE",
        "/tmp/client.pem",
    )

    resolved = resolve_config()

    assert resolved.transport == OtlpTransportConfig(
        compression="gzip",
        certificate_file="/tmp/ca.pem",
        client_key_file="/tmp/client.key",
        client_certificate_file="/tmp/client.pem",
    )


def test_signal_transport_preserves_explicit_zero_timeout():
    def conf_getter(_spark, key, default=""):
        if key == "spark.otel.exporter.otlp.traces.timeout":
            return "0"
        return default

    transport = resolve_runtime_otlp_signal_transport(
        "traces",
        OtlpTransportConfig(timeout=10),
        conf_getter=conf_getter,
    )

    assert transport.timeout == 0.0


def test_databricks_sdk_host_reads_selected_profile_from_config_file(monkeypatch, tmp_path):
    cfg = tmp_path / "databrickscfg"
    cfg.write_text(
        "\n".join(
            [
                "[DEFAULT]",
                "host = https://default-workspace.cloud.databricks.com/some/path",
                "",
                "[ZEROBUS]",
                "host = https://zerobus-workspace.cloud.databricks.com/",
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", str(cfg))
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)

    assert databricks_sdk_host("ZEROBUS") == "https://zerobus-workspace.cloud.databricks.com"
    assert databricks_sdk_host("DEFAULT") == "https://default-workspace.cloud.databricks.com"


@pytest.mark.parametrize(
    "mode, headers",
    [
        ("none", {}),
        ("custom", {"X-Api-Key": "abc"}),
    ],
)
def test_validate_config_allows_modes_without_authorization(monkeypatch, mode, headers):
    spark = _spark_conf()
    monkeypatch.setattr("pyspark_otel._export_common.AuthHeaderProvider", _FakeAuthProvider)
    requests = _capture_urlopen(monkeypatch)

    cfg = OtelConfig(
        endpoint="https://collector.example.com/api/2.0/otel",
        auth=OtelAuthConfig(mode=mode, headers=headers),
        tables=DatabricksTables(
            traces="cat.sch.traces",
            logs="cat.sch.logs",
            metrics="cat.sch.metrics",
        ),
    )

    result = validate_config(spark, config=cfg)

    assert result.ok
    assert result.auth_ok
    assert result.endpoint_ok
    assert requests
    sent_headers = dict(requests[0].header_items())
    assert "Authorization" not in sent_headers


def test_validate_config_uses_endpoint_from_explicit_config(monkeypatch):
    spark = _spark_conf()
    requests = _capture_urlopen(monkeypatch)

    cfg = OtelConfig(
        endpoint="https://collector.example.com",
        auth=OtelAuthConfig(mode="none"),
        tables=DatabricksTables(traces="cat.sch.traces"),
    )

    result = validate_config(spark, config=cfg)

    assert result.ok
    assert result.endpoint == "https://collector.example.com"
    assert requests[0].full_url == "https://collector.example.com/v1/traces"


def test_validate_config_allows_generic_otlp_endpoint_without_uc_tables(monkeypatch):
    spark = _spark_conf()
    _capture_urlopen(monkeypatch)

    cfg = OtelConfig(
        endpoint="https://collector.example.com",
        auth=OtelAuthConfig(mode="none"),
    )

    result = validate_config(spark, config=cfg)

    assert result.ok
    assert result.tables == {}


def test_validate_config_without_endpoint_returns_validation_result():
    result = validate_config(_spark_conf(), config=OtelConfig(auth=OtelAuthConfig(mode="none")))

    assert not result.ok
    assert result.endpoint == ""
    assert any("No OTLP endpoint configured" in error for error in result.errors)


def test_validate_config_includes_explicit_headers(monkeypatch):
    spark = _spark_conf()
    requests = _capture_urlopen(monkeypatch)

    cfg = OtelConfig(
        endpoint="https://collector.example.com/api/2.0/otel",
        headers={"X-Config-Header": "cfg"},
        auth=OtelAuthConfig(mode="custom", headers={"X-Auth-Header": "auth"}),
        tables=DatabricksTables(traces="cat.sch.traces"),
    )

    result = validate_config(spark, config=cfg)

    assert result.ok
    sent_headers = {key.lower(): value for key, value in requests[0].header_items()}
    assert sent_headers["x-config-header"] == "cfg"
    assert sent_headers["x-auth-header"] == "auth"
    assert sent_headers["x-databricks-uc-table-name"] == "cat.sch.traces"
    assert requests[0].data == validation_mod._minimal_otlp_trace_probe_payload()


def test_validate_config_supports_grpc_protocol(monkeypatch):

    spark = _spark_conf()
    captured = {}

    def fake_insecure_channel(target, options=None, compression=None):
        captured["target"] = target
        captured["compression"] = compression
        return _FakeGrpcChannel(captured)

    monkeypatch.setattr("grpc.insecure_channel", fake_insecure_channel)
    _install_grpc_trace_stub(monkeypatch, captured)

    cfg = OtelConfig(
        endpoint="grpc://10.0.0.2:4317",
        protocol="grpc",
        auth=OtelAuthConfig(mode="custom", headers={"x-auth-header": "auth"}),
        headers={"x-config-header": "cfg"},
        tables=DatabricksTables(traces="cat.sch.traces"),
    )

    result = validate_config(spark, config=cfg)

    assert result.ok
    assert result.auth_ok
    assert result.endpoint_ok
    assert captured["target"] == "10.0.0.2:4317"
    assert captured["ready_timeout"] == 5
    assert len(captured["request"].resource_spans) == 1
    assert ("x-config-header", "cfg") in captured["metadata"]
    assert ("x-auth-header", "auth") in captured["metadata"]
    assert captured["timeout"] == 10


def test_validate_config_supports_grpc_transport_credentials(monkeypatch, tmp_path):
    import grpc

    spark = _spark_conf()
    captured = {}

    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("ca-bytes", encoding="utf-8")
    cert_file = tmp_path / "client.pem"
    cert_file.write_text("cert-bytes", encoding="utf-8")
    key_file = tmp_path / "client.key"
    key_file.write_text("key-bytes", encoding="utf-8")

    def fake_ssl_channel_credentials(**kwargs):
        captured["credentials_kwargs"] = kwargs
        return ("creds", kwargs)

    def fake_secure_channel(target, credentials, options=None, compression=None):
        captured["target"] = target
        captured["credentials"] = credentials
        captured["compression"] = compression
        return _FakeGrpcChannel(captured)

    monkeypatch.setattr("grpc.ssl_channel_credentials", fake_ssl_channel_credentials)
    monkeypatch.setattr("grpc.secure_channel", fake_secure_channel)
    _install_grpc_trace_stub(monkeypatch, captured)

    cfg = OtelConfig(
        endpoint="https://collector.example.com:4317",
        protocol="grpc",
        auth=OtelAuthConfig(mode="none"),
        transport=OtlpTransportConfig(
            compression="gzip",
            certificate_file=str(ca_file),
            client_key_file=str(key_file),
            client_certificate_file=str(cert_file),
        ),
    )

    result = validate_config(spark, config=cfg)

    assert result.ok
    assert result.endpoint_ok
    assert captured["target"] == "collector.example.com:4317"
    assert captured["compression"] == grpc.Compression.Gzip
    assert captured["credentials_kwargs"]["root_certificates"] == b"ca-bytes"
    assert captured["credentials_kwargs"]["private_key"] == b"key-bytes"
    assert captured["credentials_kwargs"]["certificate_chain"] == b"cert-bytes"


def test_validate_config_uses_requests_tls_kwargs_for_http_transport(monkeypatch):
    spark = _spark_conf()
    captured = {}

    def fake_post(url, **kwargs):
        captured["url"] = url
        captured["kwargs"] = kwargs
        return _DummyRequestsResponse(status_code=200)

    monkeypatch.setattr("requests.post", fake_post)

    cfg = OtelConfig(
        endpoint="https://collector.example.com",
        auth=OtelAuthConfig(mode="none"),
        transport=OtlpTransportConfig(
            certificate_file="/tmp/ca.pem",
            client_key_file="/tmp/client.key",
            client_certificate_file="/tmp/client.pem",
        ),
    )

    result = validate_config(spark, config=cfg)

    assert result.ok
    assert result.endpoint_ok
    assert captured["url"] == "https://collector.example.com/v1/traces"
    assert captured["kwargs"]["data"] == validation_mod._minimal_otlp_trace_probe_payload()
    assert captured["kwargs"]["verify"] == "/tmp/ca.pem"
    assert captured["kwargs"]["cert"] == ("/tmp/client.pem", "/tmp/client.key")
    assert captured["kwargs"]["timeout"] == 10


def test_validate_config_treats_http_400_as_probe_failure(monkeypatch):
    spark = _spark_conf()

    def fake_urlopen(request, timeout=10):
        raise urllib.error.HTTPError(
            request.full_url,
            400,
            "bad request",
            hdrs=None,
            fp=None,
        )

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)

    cfg = OtelConfig(
        endpoint="https://collector.example.com/api/2.0/otel",
        auth=OtelAuthConfig(mode="none"),
        tables=DatabricksTables(traces="cat.sch.traces"),
    )

    result = validate_config(spark, config=cfg)

    assert not result.ok
    assert result.auth_ok
    assert not result.endpoint_ok
    assert result.errors == ["Endpoint error: HTTP 400"]


def test_validate_config_reports_grpc_channel_ready_timeout(monkeypatch):
    import grpc

    spark = _spark_conf()

    class _FakeReady:
        def result(self, timeout=5):
            raise grpc.FutureTimeoutError()

    monkeypatch.setattr(
        "grpc.insecure_channel",
        lambda target, options=None, compression=None: _FakeGrpcChannel(),
    )
    monkeypatch.setattr("grpc.channel_ready_future", lambda channel: _FakeReady())

    cfg = OtelConfig(
        endpoint="grpc://10.0.0.2:4317",
        protocol="grpc",
        auth=OtelAuthConfig(mode="none"),
    )

    result = validate_config(spark, config=cfg)

    assert not result.ok
    assert not result.endpoint_ok
    assert result.errors == ["Cannot reach gRPC endpoint grpc://10.0.0.2:4317: channel did not become ready"]


def test_validate_config_uses_selected_profile_for_endpoint_and_native_auth(monkeypatch):
    captured = {}
    requests = _capture_urlopen(monkeypatch)

    class _FakeAuthProvider:
        def __init__(self, spark_session, endpoint, **kwargs):
            captured["endpoint"] = endpoint
            captured["profile"] = kwargs.get("databricks_profile")

        def headers(self):
            return {"Authorization": "Bearer profile-token"}

    monkeypatch.setattr(
        "pyspark_otel.runtime_config.databricks_sdk_host",
        lambda profile: "https://profile-workspace.cloud.databricks.com" if profile == "DEFAULT" else "",
    )
    monkeypatch.setattr("pyspark_otel._export_common.AuthHeaderProvider", _FakeAuthProvider)

    cfg = OtelConfig(
        profile="DEFAULT",
        auth=OtelAuthConfig(mode="native"),
        tables=DatabricksTables(traces="cat.sch.traces"),
    )

    result = validate_config(None, config=cfg)

    assert result.ok
    assert captured["profile"] == "DEFAULT"
    assert captured["endpoint"] == "https://profile-workspace.cloud.databricks.com/api/2.0/otel"
    assert requests[0].full_url == "https://profile-workspace.cloud.databricks.com/api/2.0/otel/v1/traces"


def test_validate_config_uses_shared_auth_resolution(monkeypatch):
    spark = _spark_conf()
    requests = _capture_urlopen(monkeypatch)
    monkeypatch.setattr(
        "pyspark_otel._export_common.resolve_auth_headers",
        lambda spark_session, config, endpoint: {"Authorization": "Bearer runtime-token"},
    )

    cfg = OtelConfig(
        endpoint="https://collector.example.com/api/2.0/otel",
        auth=OtelAuthConfig(mode="native"),
        tables=DatabricksTables(traces="cat.sch.traces"),
    )

    result = validate_config(spark, config=cfg)

    assert result.ok
    sent_headers = dict(requests[0].header_items())
    assert sent_headers["Authorization"] == "Bearer runtime-token"
