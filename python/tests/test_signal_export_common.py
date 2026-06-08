"""Shared tests for standalone signal export entrypoints."""

from __future__ import annotations

import importlib
import inspect
import json
import logging
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from unittest.mock import MagicMock, patch

import pytest

from pyspark_otel._zerobus import X_ZEROBUS_SDK_HEADER, ZERO_BUS_PRODUCER_ID_HEADER
from pyspark_otel.config import OtelConfig
from tests.fakes import FakeSparkSession as _FakeSparkSession


@dataclass(frozen=True)
class SignalExportCase:
    module_name: str
    configure_name: str
    unconfigure_name: str
    provider_attr: str
    provider_kind: str
    table_kw: str
    table_value: str
    service_name: str
    exporter_target: str


CASES = [
    SignalExportCase(
        module_name="pyspark_otel.log_export",
        configure_name="configure_log_export",
        unconfigure_name="unconfigure_log_export",
        provider_attr="_logger_provider",
        provider_kind="logger",
        table_kw="logs_table",
        table_value="obs.logs",
        service_name="log-app",
        exporter_target="opentelemetry.exporter.otlp.proto.grpc._log_exporter.OTLPLogExporter",
    ),
    SignalExportCase(
        module_name="pyspark_otel.trace_export",
        configure_name="configure_trace_export",
        unconfigure_name="unconfigure_trace_export",
        provider_attr="_tracer_provider",
        provider_kind="tracer",
        table_kw="traces_table",
        table_value="obs.traces",
        service_name="trace-app",
        exporter_target="opentelemetry.exporter.otlp.proto.grpc.trace_exporter.OTLPSpanExporter",
    ),
    SignalExportCase(
        module_name="pyspark_otel.metric_export",
        configure_name="configure_metric_export",
        unconfigure_name="unconfigure_metric_export",
        provider_attr="_meter_provider",
        provider_kind="meter",
        table_kw="metrics_table",
        table_value="obs.metrics",
        service_name="metric-app",
        exporter_target="opentelemetry.exporter.otlp.proto.grpc.metric_exporter.OTLPMetricExporter",
    ),
]
DEFAULT_TABLE_BY_SIGNAL = {
    "logs": "otel_logs",
    "traces": "otel_spans",
    "metrics": "otel_metrics",
}
WORKSPACE_HOST = "https://profile-workspace.cloud.databricks.com"
WORKSPACE_OTLP_ENDPOINT = f"{WORKSPACE_HOST}/api/2.0/otel"


def _case_module(case: SignalExportCase):
    return importlib.import_module(case.module_name)


def _configure(case: SignalExportCase):
    return getattr(_case_module(case), case.configure_name)


def _unconfigure(case: SignalExportCase):
    return getattr(_case_module(case), case.unconfigure_name)


def _provider(case: SignalExportCase):
    module = _case_module(case)
    return getattr(module, case.provider_attr)


def _global_provider(case: SignalExportCase):
    if case.provider_kind == "tracer":
        from opentelemetry import trace

        return trace.get_tracer_provider()
    if case.provider_kind == "meter":
        from opentelemetry import metrics

        return metrics.get_meter_provider()

    from opentelemetry._logs import get_logger_provider

    return get_logger_provider()


def _stub_validation_and_auth(monkeypatch, validation=None):
    monkeypatch.setattr(
        "pyspark_otel.config.OtelHandle._auto_validate",
        validation or (lambda self, raise_on_error=False: None),
    )
    monkeypatch.setattr("pyspark_otel._export_common.resolve_auth_headers", lambda *args, **kwargs: {})


def _stub_profile_resolution(monkeypatch, captured):
    def fake_databricks_sdk_host(profile):
        captured["host_profile"] = profile
        return WORKSPACE_HOST if profile == "DEFAULT" else ""

    def fake_sdk_auth_headers(endpoint, profile=""):
        captured["auth_endpoint"] = endpoint
        captured["auth_profile"] = profile
        return {"Authorization": "Bearer profile-token"}

    monkeypatch.setattr("pyspark_otel.runtime_config.databricks_sdk_host", fake_databricks_sdk_host)
    monkeypatch.setattr("pyspark_otel.config.databricks_sdk_host", fake_databricks_sdk_host)
    monkeypatch.setattr("pyspark_otel._export_common.sdk_auth_headers", fake_sdk_auth_headers)


def test_native_auth_allowlist_normalizes_default_https_port(monkeypatch):
    from pyspark_otel._export_headers import _allows_native_databricks_auth

    monkeypatch.setattr("pyspark_otel.config.databricks_sdk_host", lambda _profile="": "")

    assert _allows_native_databricks_auth(
        object(),
        "https://workspace.example.com:443/api/2.0/otel",
        runtime_host_detector=lambda *args, **kwargs: "https://workspace.example.com",
    )


@contextmanager
def _configured_signal(case: SignalExportCase, *args, **kwargs):
    handle = _configure(case)(*args, **kwargs)
    try:
        yield handle
    finally:
        _unconfigure(case)()


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_returns_handle(case, monkeypatch):
    _stub_validation_and_auth(monkeypatch)

    with _configured_signal(
        case,
        _FakeSparkSession(),
        endpoint="https://collector.example.com/api/2.0/otel",
        service_name=case.service_name,
        **{case.table_kw: case.table_value},
        create_tables=False,
    ) as handle:
        assert handle.config.endpoint == "https://collector.example.com/api/2.0/otel"
        assert handle.config.service_name == case.service_name
        assert getattr(handle.config.tables, case.table_kw.replace("_table", "")) == case.table_value


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_signal_export_handle_close_unconfigures_provider(case, monkeypatch):
    _stub_validation_and_auth(monkeypatch)

    handle = _configure(case)(
        _FakeSparkSession(),
        endpoint="https://collector.example.com/api/2.0/otel",
        service_name=case.service_name,
        **{case.table_kw: case.table_value},
        create_tables=False,
    )

    try:
        assert _provider(case) is not None
        handle.close()
        assert handle.closed is True
        assert _provider(case) is None
        handle.close()
    finally:
        _unconfigure(case)()


def test_trace_export_console_only_writes_jsonl(capsys):
    from opentelemetry import trace

    from pyspark_otel.trace_export import configure_trace_export, unconfigure_trace_export

    handle = configure_trace_export(_FakeSparkSession(), console=True, service_name="console-trace")
    try:
        tracer = trace.get_tracer("tests.console")
        with tracer.start_as_current_span("console.trace"):
            pass
        handle.close()
    finally:
        unconfigure_trace_export()

    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["name"] == "console.trace"
    assert payload["resource"]["attributes"]["service.name"] == "console-trace"


def test_trace_export_console_can_coexist_with_otlp_endpoint(monkeypatch, capsys):
    from opentelemetry import trace
    from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

    from pyspark_otel.trace_export import configure_trace_export, unconfigure_trace_export

    exported = []

    class RecordingExporter(SpanExporter):
        def export(self, spans):
            exported.extend(spans)
            return SpanExportResult.SUCCESS

        def shutdown(self):
            pass

    def fake_build_otlp_exporter(signal, endpoint, protocol, headers, **kwargs):
        assert signal == "traces"
        assert endpoint == "https://collector.example.com/api/2.0/otel"
        return RecordingExporter(), f"{endpoint}/v1/traces"

    monkeypatch.setattr("pyspark_otel._export_common.build_otlp_exporter", fake_build_otlp_exporter)
    _stub_validation_and_auth(monkeypatch)

    handle = configure_trace_export(
        _FakeSparkSession(),
        endpoint="https://collector.example.com/api/2.0/otel",
        console=True,
        service_name="console-and-otlp",
    )
    try:
        tracer = trace.get_tracer("tests.console")
        with tracer.start_as_current_span("console.and.otlp"):
            pass
        handle.close()
    finally:
        unconfigure_trace_export()

    assert [span.name for span in exported] == ["console.and.otlp"]
    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert json.loads(lines[0])["name"] == "console.and.otlp"


def test_log_export_console_only_writes_jsonl(capsys):
    from pyspark_otel.log_export import configure_log_export, unconfigure_log_export

    handle = configure_log_export(
        _FakeSparkSession(),
        console=True,
        logger_name="tests.console.log",
        service_name="console-log",
    )
    try:
        logging.getLogger("tests.console.log").warning("console log body")
        handle.close()
    finally:
        unconfigure_log_export()

    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["body"] == "console log body"
    assert payload["resource"]["attributes"]["service.name"] == "console-log"


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_uses_destination_schema_and_profile(case, monkeypatch):
    monkeypatch.setattr("pyspark_otel.config.OtelHandle._auto_validate", lambda self, raise_on_error=False: None)
    captured = {}
    _stub_profile_resolution(monkeypatch, captured)

    def fake_build_otlp_exporter(
        signal,
        endpoint,
        protocol,
        headers,
        *,
        timeout=None,
        transport=None,
        endpoint_is_signal_specific=False,
    ):
        captured["signal"] = signal
        captured["endpoint"] = endpoint
        captured["headers"] = dict(headers)
        captured["endpoint_is_signal_specific"] = endpoint_is_signal_specific
        return MagicMock(), f"{endpoint.rstrip('/')}/v1/{signal}"

    monkeypatch.setattr("pyspark_otel._export_common.build_otlp_exporter", fake_build_otlp_exporter)

    signal = case.table_kw.replace("_table", "")
    expected_table = f"main.otel.{DEFAULT_TABLE_BY_SIGNAL[signal]}"
    with _configured_signal(
        case,
        None,
        destination="main.otel",
        profile="DEFAULT",
        service_name=case.service_name,
        create_tables=False,
    ) as handle:
        assert handle.config.endpoint == WORKSPACE_OTLP_ENDPOINT
        assert handle.config.profile == "DEFAULT"
        assert getattr(handle.config.tables, signal) == expected_table
        assert captured["auth_endpoint"] == WORKSPACE_OTLP_ENDPOINT
        assert captured["auth_profile"] == "DEFAULT"
        assert captured["headers"]["Authorization"] == "Bearer profile-token"
        assert captured["headers"]["X-Databricks-UC-Table-Name"] == expected_table
        assert captured["headers"][X_ZEROBUS_SDK_HEADER].startswith("zerobus-sdk-python-sparkotel/")
        assert captured["headers"][ZERO_BUS_PRODUCER_ID_HEADER] == "spark-otel"


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_uses_env_profile_with_destination(case, monkeypatch):
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "DEFAULT")
    monkeypatch.setattr("pyspark_otel.config.OtelHandle._auto_validate", lambda self, raise_on_error=False: None)
    captured = {}
    _stub_profile_resolution(monkeypatch, captured)
    monkeypatch.setattr(
        "pyspark_otel._export_common.build_otlp_exporter",
        lambda signal, endpoint, protocol, headers, **kwargs: (MagicMock(), f"{endpoint.rstrip('/')}/v1/{signal}"),
    )

    signal = case.table_kw.replace("_table", "")
    with _configured_signal(case, None, destination="main.otel", create_tables=False) as handle:
        assert handle.config.endpoint == WORKSPACE_OTLP_ENDPOINT
        assert handle.config.profile == "DEFAULT"
        assert getattr(handle.config.tables, signal) == f"main.otel.{DEFAULT_TABLE_BY_SIGNAL[signal]}"


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_rejects_three_part_destination(case, monkeypatch):
    _stub_validation_and_auth(monkeypatch)

    signal = case.table_kw.replace("_table", "")
    table = f"main.otel.custom_{signal}"
    with pytest.raises(ValueError, match=f"pass {case.table_kw}="):
        _configure(case)(
            None,
            destination=table,
            endpoint="https://collector.example.com/otel",
            create_tables=False,
        )


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_explicit_table_wins_over_destination(case, monkeypatch):
    _stub_validation_and_auth(monkeypatch)

    signal = case.table_kw.replace("_table", "")
    custom_table = f"other.schema.custom_{signal}"
    with _configured_signal(
        case,
        None,
        destination="main.otel",
        endpoint="https://collector.example.com/otel",
        create_tables=False,
        **{case.table_kw: custom_table},
    ) as handle:
        assert getattr(handle.config.tables, signal) == custom_table


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_rejects_table_path_destination(case):
    with pytest.raises(ValueError, match=f"pass {case.table_kw}="):
        _configure(case)(
            None,
            destination="main.otel.custom_table",
            endpoint="https://collector.example.com/otel",
            create_tables=False,
        )


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_public_configure_signature_has_no_private_resource_kw(case):
    assert "_resource" not in inspect.signature(_configure(case)).parameters
    assert "resource" not in inspect.signature(_configure(case)).parameters


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_includes_resolved_generic_otlp_headers(case, monkeypatch):
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_HEADERS", "x-base=base,x-shared=base")
    monkeypatch.setenv("PYSPARK_OTEL_EXPORTER_OTLP_HEADERS", "x-pyspark=pyspark,x-shared=pyspark")
    _stub_validation_and_auth(monkeypatch)

    captured = {}

    def fake_build_otlp_exporter(
        signal,
        endpoint,
        protocol,
        headers,
        *,
        timeout=None,
        transport=None,
        endpoint_is_signal_specific=False,
    ):
        captured["headers"] = dict(headers)
        return MagicMock(), f"{endpoint.rstrip('/')}/v1/{signal}"

    monkeypatch.setattr(
        "pyspark_otel._export_common.build_otlp_exporter",
        fake_build_otlp_exporter,
    )

    spark = MagicMock()
    values = {
        "spark.otel.exporter.otlp.headers": "x-spark=spark,x-shared=spark",
    }

    def _get(key):
        if key in values:
            return values[key]
        raise Exception("not set")

    spark.conf.get.side_effect = _get

    with _configured_signal(
        case,
        spark,
        config=OtelConfig(
            endpoint="https://collector.example.com/api/2.0/otel",
            headers={"x-explicit": "explicit", "x-shared": "explicit"},
        ),
        create_tables=False,
    ) as handle:
        expected_headers = {
            "x-base": "base",
            "x-pyspark": "pyspark",
            "x-spark": "spark",
            "x-explicit": "explicit",
            "x-shared": "explicit",
        }
        assert handle.config.headers == expected_headers
        assert {key: captured["headers"][key] for key in expected_headers} == expected_headers
        assert captured["headers"][X_ZEROBUS_SDK_HEADER].startswith("zerobus-sdk-python-sparkotel/")
        assert captured["headers"][ZERO_BUS_PRODUCER_ID_HEADER] == "spark-otel"


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_applies_signal_specific_otlp_env(case, monkeypatch):
    signal = case.table_kw.replace("_table", "")
    env_signal = signal.upper()
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://base.example.com/otel")
    monkeypatch.setenv(f"OTEL_EXPORTER_OTLP_{env_signal}_ENDPOINT", f"https://{signal}.example.com/otel")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_HEADERS", "x-shared=base,x-base=1")
    monkeypatch.setenv(f"OTEL_EXPORTER_OTLP_{env_signal}_HEADERS", "x-shared=signal,x-signal=1")
    monkeypatch.setenv(f"OTEL_EXPORTER_OTLP_{env_signal}_TIMEOUT", "12.5")
    _stub_validation_and_auth(monkeypatch)

    captured = {}

    def fake_build_otlp_exporter(
        signal_name,
        endpoint,
        protocol,
        headers,
        *,
        timeout=None,
        transport=None,
        endpoint_is_signal_specific=False,
    ):
        captured["signal"] = signal_name
        captured["endpoint"] = endpoint
        captured["headers"] = dict(headers)
        captured["timeout"] = timeout
        captured["transport"] = transport
        captured["endpoint_is_signal_specific"] = endpoint_is_signal_specific
        return MagicMock(), f"{endpoint.rstrip('/')}/v1/{signal_name}"

    monkeypatch.setattr(
        "pyspark_otel._export_common.build_otlp_exporter",
        fake_build_otlp_exporter,
    )

    with _configured_signal(case, _FakeSparkSession(), create_tables=False) as handle:
        assert handle.config.endpoint == f"https://{signal}.example.com/otel"
        assert captured["endpoint"] == f"https://{signal}.example.com/otel"
        assert captured["headers"]["x-base"] == "1"
        assert captured["headers"]["x-signal"] == "1"
        assert captured["headers"]["x-shared"] == "signal"
        assert captured["timeout"] == 12.5
        assert captured["transport"].timeout == 12.5
        assert captured["endpoint_is_signal_specific"] is True


def test_configure_signal_export_rejects_unsupported_otlp_protocol(monkeypatch):
    case = CASES[1]
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "https://traces.example.com/otel")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "http/json")
    _stub_validation_and_auth(monkeypatch)

    with pytest.raises(ValueError, match="Unsupported OTLP protocol"):
        _configure(case)(_FakeSparkSession(), create_tables=False)


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
@pytest.mark.parametrize(
    ("validation", "expected_raise"),
    [
        ("warn", False),
        ("raise", True),
    ],
)
def test_configure_signal_export_probes_only_when_requested(case, validation, expected_raise, monkeypatch):
    validation_modes = []
    _stub_validation_and_auth(monkeypatch, lambda self, raise_on_error=False: validation_modes.append(raise_on_error))

    with _configured_signal(
        case,
        _FakeSparkSession(),
        endpoint="https://collector.example.com/api/2.0/otel",
        service_name=case.service_name,
        validation=validation,
        create_tables=False,
    ):
        assert validation_modes == [expected_raise]


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_skips_validation_when_off(case, monkeypatch):
    validation_hook = MagicMock()
    _stub_validation_and_auth(monkeypatch, validation_hook)

    with _configured_signal(
        case,
        _FakeSparkSession(),
        endpoint="https://collector.example.com/api/2.0/otel",
        service_name=case.service_name,
        validation="off",
        create_tables=False,
    ):
        validation_hook.assert_not_called()


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_reconfigure_failure_keeps_previous_provider(case, monkeypatch):
    _stub_validation_and_auth(monkeypatch)

    def build_exporter(signal, endpoint, protocol, headers, **kwargs):
        if "new" in endpoint:
            raise RuntimeError("new exporter failed")
        return MagicMock(), f"{endpoint.rstrip('/')}/v1/{signal}"

    monkeypatch.setattr("pyspark_otel._export_common.build_otlp_exporter", build_exporter)

    with _configured_signal(
        case,
        _FakeSparkSession(),
        endpoint="https://old.example.com/api/2.0/otel",
        create_tables=False,
    ):
        previous_provider = _provider(case)

        with pytest.raises(RuntimeError, match="new exporter failed"):
            _configure(case)(
                _FakeSparkSession(),
                endpoint="https://new.example.com/api/2.0/otel",
                create_tables=False,
            )

        assert _provider(case) is previous_provider


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
@pytest.mark.parametrize("validation", [True, False, "true", "strict"])
def test_configure_signal_export_rejects_non_string_and_legacy_validation_modes(case, validation):
    with pytest.raises((TypeError, ValueError), match="validation must be one of"):
        _configure(case)(
            _FakeSparkSession(),
            endpoint="https://collector.example.com/api/2.0/otel",
            validation=validation,
            create_tables=False,
        )


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_sets_global_provider(case, monkeypatch):
    _stub_validation_and_auth(monkeypatch)

    with _configured_signal(
        case,
        _FakeSparkSession(),
        endpoint="https://collector.example.com/api/2.0/otel",
        create_tables=False,
    ):
        provider = _global_provider(case)
        if hasattr(provider, "delegate_is"):
            assert provider.delegate_is(_provider(case))
        else:
            assert _provider(case) is not None


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_raises_without_endpoint(case):
    spark = _FakeSparkSession()

    with pytest.raises(ValueError, match="No OTLP endpoint configured"):
        _configure(case)(spark, create_tables=False)


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_reconfigure_shuts_down_previous(case, monkeypatch):
    _stub_validation_and_auth(monkeypatch)

    spark = _FakeSparkSession()
    _configure(case)(
        spark,
        endpoint="https://first.example.com/otel",
        create_tables=False,
    )
    provider1 = _global_provider(case)
    delegate1 = _provider(case)
    with _configured_signal(
        case,
        spark,
        endpoint="https://second.example.com/otel",
        create_tables=False,
    ) as handle2:
        assert handle2.config.endpoint == "https://second.example.com/otel"
        provider2 = _global_provider(case)
        delegate2 = _provider(case)
        assert provider2 is provider1
        assert delegate2 is not delegate1
        if hasattr(provider2, "delegate_is"):
            assert provider2.delegate_is(delegate2)
        else:
            assert delegate2 is not None


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_uses_grpc_exporter_when_protocol_grpc(case, monkeypatch):
    _stub_validation_and_auth(monkeypatch)

    spark = _FakeSparkSession()
    captured = {}

    def fake_exporter(**kwargs):
        captured.update(kwargs)
        return MagicMock()

    with patch(case.exporter_target, side_effect=fake_exporter), _configured_signal(
        case,
        spark,
        config=OtelConfig(endpoint="grpc://10.0.0.2:4317", protocol="grpc"),
        create_tables=False,
    ):
        assert captured["endpoint"] == "10.0.0.2:4317"
        assert captured["insecure"] is True


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_rolls_back_partial_setup(case, monkeypatch):
    _stub_validation_and_auth(monkeypatch)

    bind_target = f"pyspark_otel._export_common.bind_global_{case.provider_kind}_provider"
    monkeypatch.setattr(
        bind_target,
        lambda provider: (_ for _ in ()).throw(RuntimeError("boom")),
    )

    spark = _FakeSparkSession()

    with pytest.raises(RuntimeError, match="boom"):
        _configure(case)(
            spark,
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
        )

    assert _provider(case) is None


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_configure_signal_export_rolls_back_when_auto_validate_fails(case, monkeypatch):
    _stub_validation_and_auth(
        monkeypatch,
        lambda self, raise_on_error=False: (_ for _ in ()).throw(RuntimeError("bad validation")),
    )

    spark = _FakeSparkSession()

    with pytest.raises(RuntimeError, match="bad validation"):
        _configure(case)(
            spark,
            endpoint="https://collector.example.com/api/2.0/otel",
            validation="raise",
            create_tables=False,
        )

    assert _provider(case) is None


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.module_name.rsplit(".", 1)[-1])
def test_unconfigure_is_idempotent(case):
    _unconfigure(case)()
    _unconfigure(case)()


def test_configure_metric_export_does_not_hold_module_lock_during_setup(monkeypatch):
    from pyspark_otel import metric_export as metric_mod

    entered = threading.Event()
    release = threading.Event()
    configure_errors = []

    def slow_configure(*_args, **_kwargs):
        entered.set()
        assert release.wait(timeout=2.0)
        raise RuntimeError("setup stopped")

    monkeypatch.setattr("pyspark_otel._export_common.configure_standalone_export", slow_configure)

    def run_configure():
        try:
            metric_mod.configure_metric_export(
                endpoint="https://collector.example.com/api/2.0/otel",
                create_tables=False,
            )
        except RuntimeError as exc:
            configure_errors.append(str(exc))

    configure_thread = threading.Thread(target=run_configure)
    configure_thread.start()
    assert entered.wait(timeout=1.0)

    unconfigure_thread = threading.Thread(
        target=metric_mod.unconfigure_metric_export
    )
    unconfigure_thread.start()
    unconfigure_thread.join(timeout=0.2)

    release.set()
    configure_thread.join(timeout=2.0)

    assert not unconfigure_thread.is_alive()
    assert not configure_thread.is_alive()
    assert configure_errors == ["setup stopped"]


def test_configure_metric_export_cancels_if_unconfigured_during_setup(monkeypatch):
    from pyspark_otel import metric_export as metric_mod

    metric_mod.unconfigure_metric_export()
    entered = threading.Event()
    release = threading.Event()
    configure_errors = []
    unbound = []

    class _Provider:
        def __init__(self):
            self.shutdown_calls = 0

        def force_flush(self, timeout_millis=None):
            return True

        def shutdown(self):
            self.shutdown_calls += 1

    provider = _Provider()

    def slow_configure(*_args, **_kwargs):
        entered.set()
        assert release.wait(timeout=2.0)
        return object(), provider

    monkeypatch.setattr("pyspark_otel._export_common.configure_standalone_export", slow_configure)
    monkeypatch.setattr(
        "pyspark_otel._export_common.unbind_global_meter_provider",
        lambda active_provider: unbound.append(active_provider),
    )

    def run_configure():
        try:
            metric_mod.configure_metric_export(
                endpoint="https://collector.example.com/api/2.0/otel",
                create_tables=False,
            )
        except RuntimeError as exc:
            configure_errors.append(str(exc))

    configure_thread = threading.Thread(target=run_configure)
    configure_thread.start()
    assert entered.wait(timeout=1.0)

    metric_mod.unconfigure_metric_export()
    release.set()
    configure_thread.join(timeout=2.0)

    assert not configure_thread.is_alive()
    assert configure_errors == [
        "metric export configuration was cancelled by unconfigure_metric_export"
    ]
    assert metric_mod._meter_provider is None
    assert unbound == [provider]
    assert provider.shutdown_calls == 1


def test_configure_metric_export_serializes_concurrent_setups(monkeypatch):
    from pyspark_otel import metric_export as metric_mod

    entered_first = threading.Event()
    release_first = threading.Event()
    first_can_exit = threading.Event()
    active = 0
    max_active = 0
    calls = []

    class _Provider:
        def force_flush(self, timeout_millis=None):
            return True

        def shutdown(self):
            return None

    def slow_configure(*_args, **_kwargs):
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        call_index = len(calls)
        calls.append(call_index)
        if call_index == 0:
            entered_first.set()
            assert release_first.wait(timeout=2.0)
        active -= 1
        if call_index == 0:
            first_can_exit.set()
        return object(), _Provider()

    monkeypatch.setattr("pyspark_otel._export_common.configure_standalone_export", slow_configure)

    first = threading.Thread(target=metric_mod.configure_metric_export, kwargs={"endpoint": "https://collector/otel"})
    second = threading.Thread(target=metric_mod.configure_metric_export, kwargs={"endpoint": "https://collector/otel"})
    first.start()
    assert entered_first.wait(timeout=1.0)
    second.start()

    assert calls == [0]
    release_first.set()
    first.join(timeout=2.0)
    assert first_can_exit.wait(timeout=1.0)
    second.join(timeout=2.0)

    try:
        assert not first.is_alive()
        assert not second.is_alive()
        assert calls == [0, 1]
        assert max_active == 1
    finally:
        metric_mod.unconfigure_metric_export()


def test_configure_metric_export_passes_metric_views_to_meter_provider(monkeypatch):
    from pyspark_otel.metric_export import configure_metric_export, unconfigure_metric_export

    captured = {}
    metric_views = [object()]

    class FakeMetricReader:
        def __init__(self, exporter, export_interval_millis: int) -> None:
            captured["reader_exporter"] = exporter
            captured["reader_interval"] = export_interval_millis

    class FakeMeterProvider:
        def __init__(self, *, resource, metric_readers, views) -> None:
            captured["resource"] = resource
            captured["metric_readers"] = metric_readers
            captured["views"] = views

        def force_flush(self, timeout_millis: int = 30000) -> None:
            captured["force_flush_timeout"] = timeout_millis

        def shutdown(self) -> None:
            captured["shutdown"] = True

    fake_exporter = object()
    monkeypatch.setattr("pyspark_otel.config.OtelHandle._auto_validate", lambda self, raise_on_error=False: None)
    monkeypatch.setattr("pyspark_otel._export_common.resolve_auth_headers", lambda *args, **kwargs: {})
    monkeypatch.setattr(
        "pyspark_otel._export_common.build_otlp_exporter",
        lambda *args, **kwargs: (fake_exporter, "https://collector.example.com/v1/metrics"),
    )
    monkeypatch.setattr("opentelemetry.sdk.metrics.MeterProvider", FakeMeterProvider)
    monkeypatch.setattr("opentelemetry.sdk.metrics.export.PeriodicExportingMetricReader", FakeMetricReader)

    configure_metric_export(
        _FakeSparkSession(),
        endpoint="https://collector.example.com/otel",
        create_tables=False,
        export_interval_millis=1234,
        metric_views=metric_views,
    )

    try:
        assert captured["reader_exporter"] is fake_exporter
        assert captured["reader_interval"] == 1234
        assert captured["views"] == tuple(metric_views)
    finally:
        unconfigure_metric_export()


def test_configure_metric_export_drops_sdk_self_metrics_by_default(monkeypatch):
    from pyspark_otel.metric_export import configure_metric_export, unconfigure_metric_export

    captured = {}

    class FakeMetricReader:
        def __init__(self, exporter, export_interval_millis: int) -> None:
            pass

    class FakeMeterProvider:
        def __init__(self, *, resource, metric_readers, views) -> None:
            captured["views"] = views

        def force_flush(self, timeout_millis: int = 30000) -> None:
            pass

        def shutdown(self) -> None:
            pass

    monkeypatch.setattr("pyspark_otel.config.OtelHandle._auto_validate", lambda self, raise_on_error=False: None)
    monkeypatch.setattr("pyspark_otel._export_common.resolve_auth_headers", lambda *args, **kwargs: {})
    monkeypatch.setattr(
        "pyspark_otel._export_common.build_otlp_exporter",
        lambda *args, **kwargs: (object(), "https://collector.example.com/v1/metrics"),
    )
    monkeypatch.setattr("opentelemetry.sdk.metrics.MeterProvider", FakeMeterProvider)
    monkeypatch.setattr("opentelemetry.sdk.metrics.export.PeriodicExportingMetricReader", FakeMetricReader)

    configure_metric_export(
        _FakeSparkSession(),
        endpoint="https://collector.example.com/otel",
        create_tables=False,
    )

    try:
        default_views = captured["views"]
        assert len(default_views) == 1
        assert default_views[0]._instrument_name == "otel.sdk.*"
    finally:
        unconfigure_metric_export()


def test_bind_global_tracer_provider_respects_existing_user_provider(monkeypatch):
    import pyspark_otel._provider_bind as provider_bind

    existing_provider = object()
    set_provider = MagicMock()

    monkeypatch.setattr(provider_bind, "_global_tracer_provider", None)
    monkeypatch.setattr(provider_bind.trace, "get_tracer_provider", lambda: existing_provider)
    monkeypatch.setattr(provider_bind.trace, "set_tracer_provider", set_provider)

    assert provider_bind.bind_global_tracer_provider(object()) is False
    set_provider.assert_not_called()


def test_bind_global_meter_provider_respects_existing_user_provider(monkeypatch):
    import pyspark_otel._provider_bind as provider_bind

    existing_provider = object()
    set_provider = MagicMock()

    monkeypatch.setattr(provider_bind, "_global_meter_provider", None)
    monkeypatch.setattr(provider_bind.metrics, "get_meter_provider", lambda: existing_provider)
    monkeypatch.setattr(provider_bind.metrics, "set_meter_provider", set_provider)

    assert provider_bind.bind_global_meter_provider(object()) is False
    set_provider.assert_not_called()


def test_bind_global_logger_provider_respects_existing_user_provider(monkeypatch):
    import opentelemetry._logs as otel_logs

    import pyspark_otel._provider_bind as provider_bind

    existing_provider = object()
    set_provider = MagicMock()

    monkeypatch.setattr(provider_bind, "_global_logger_provider", None)
    monkeypatch.setattr(otel_logs, "get_logger_provider", lambda: existing_provider)
    monkeypatch.setattr(otel_logs, "set_logger_provider", set_provider)

    assert provider_bind.bind_global_logger_provider(object()) is False
    set_provider.assert_not_called()
