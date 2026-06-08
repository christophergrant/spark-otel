import logging
from types import SimpleNamespace

import pytest

from pyspark_otel._export_common import build_otlp_exporter, shutdown_provider
from pyspark_otel._zerobus import (
    X_ZEROBUS_SDK_HEADER,
    ZERO_BUS_PRODUCER_ID_HEADER,
    with_zerobus_attribution_headers,
)
from pyspark_otel.config import OtlpTransportConfig


def test_shutdown_provider_logs_suppressed_failures(caplog):
    class _Provider:
        def force_flush(self, timeout_millis):
            raise RuntimeError("flush failed")

        def shutdown(self):
            raise AssertionError("not reached")

    with caplog.at_level(logging.DEBUG, logger="pyspark.otel.export_common"):
        shutdown_provider(_Provider())

    assert "Failed to flush or shut down OpenTelemetry provider" in caplog.text


def test_build_otlp_exporter_passes_http_transport_kwargs(monkeypatch, tmp_path):
    captured = {}

    class _FakeExporter:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(
        "pyspark_otel._export_common.importlib.import_module",
        lambda _name: SimpleNamespace(OTLPSpanExporter=_FakeExporter),
    )

    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("ca", encoding="utf-8")
    cert_file = tmp_path / "client.pem"
    cert_file.write_text("cert", encoding="utf-8")
    key_file = tmp_path / "client.key"
    key_file.write_text("key", encoding="utf-8")

    exporter, endpoint = build_otlp_exporter(
        "traces",
        "https://collector.example.com:4318",
        "http/protobuf",
        {"x-otlp": "1"},
        timeout=1.5,
        transport=OtlpTransportConfig(
            compression="gzip",
            certificate_file=str(ca_file),
            client_key_file=str(key_file),
            client_certificate_file=str(cert_file),
        ),
    )

    assert exporter is not None
    assert endpoint == "https://collector.example.com:4318/v1/traces"
    assert captured["headers"] == {"x-otlp": "1"}
    assert captured["timeout"] == 1.5
    assert captured["endpoint"] == "https://collector.example.com:4318/v1/traces"
    assert captured["certificate_file"] == str(ca_file)
    assert captured["client_key_file"] == str(key_file)
    assert captured["client_certificate_file"] == str(cert_file)


def test_build_otlp_exporter_uses_signal_specific_http_endpoint_as_is(monkeypatch):
    captured = {}

    class _FakeExporter:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(
        "pyspark_otel._export_common.importlib.import_module",
        lambda _name: SimpleNamespace(OTLPSpanExporter=_FakeExporter),
    )

    exporter, endpoint = build_otlp_exporter(
        "traces",
        "https://collector.example.com/custom-traces",
        "http/protobuf",
        {},
        endpoint_is_signal_specific=True,
    )

    assert exporter is not None
    assert endpoint == "https://collector.example.com/custom-traces"
    assert captured["endpoint"] == "https://collector.example.com/custom-traces"


def test_zerobus_attribution_headers_override_case_insensitively():
    headers = with_zerobus_attribution_headers(
        {
            "X-Zerobus-Sdk": "custom-source",
            "X-Zerobus-Producer-Id": "custom-producer",
            "x-custom": "keep",
        }
    )

    assert headers == {
        "x-custom": "keep",
        X_ZEROBUS_SDK_HEADER: "custom-source",
        ZERO_BUS_PRODUCER_ID_HEADER: "custom-producer",
    }


def test_build_otlp_exporter_passes_grpc_transport_kwargs(monkeypatch, tmp_path):
    captured = {}

    class _FakeExporter:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(
        "pyspark_otel._export_common.importlib.import_module",
        lambda _name: SimpleNamespace(OTLPSpanExporter=_FakeExporter),
    )

    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("ca", encoding="utf-8")
    cert_file = tmp_path / "client.pem"
    cert_file.write_text("cert", encoding="utf-8")
    key_file = tmp_path / "client.key"
    key_file.write_text("key", encoding="utf-8")

    def fake_ssl_channel_credentials(**kwargs):
        return ("creds", kwargs)

    monkeypatch.setattr("grpc.ssl_channel_credentials", fake_ssl_channel_credentials)

    exporter, endpoint = build_otlp_exporter(
        "traces",
        "https://collector.example.com:4317",
        "grpc",
        {"x-otlp": "1"},
        timeout=2.0,
        transport=OtlpTransportConfig(
            compression="gzip",
            certificate_file=str(ca_file),
            client_key_file=str(key_file),
            client_certificate_file=str(cert_file),
        ),
    )

    assert exporter is not None
    assert endpoint == "collector.example.com:4317"
    assert captured["headers"] == {"x-otlp": "1"}
    assert captured["timeout"] == 2.0
    assert captured["endpoint"] == "collector.example.com:4317"
    assert captured["insecure"] is False
    assert captured["credentials"][0] == "creds"


def test_build_otlp_exporter_rejects_tls_on_insecure_grpc(monkeypatch, tmp_path):
    monkeypatch.setattr(
        "pyspark_otel._export_common.importlib.import_module",
        lambda _name: SimpleNamespace(OTLPSpanExporter=object),
    )

    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("ca", encoding="utf-8")

    with pytest.raises(ValueError, match="secure endpoint"):
        build_otlp_exporter(
            "traces",
            "grpc://collector.example.com:4317",
            "grpc",
            {},
            transport=OtlpTransportConfig(certificate_file=str(ca_file)),
        )
