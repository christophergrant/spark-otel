import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError

import pyspark_otel._streaming_providers as streaming_providers_mod
import pyspark_otel.streaming as streaming_mod
import pyspark_otel.validation as validation_mod
from pyspark_otel._optional_deps import optional_dependency_message

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python 3.10 fallback
    import tomli as tomllib


PROJECT_DIR = Path(__file__).resolve().parents[1]


def test_compute_matrix_reports_all_supported_compute_models():
    result = _run_json("scripts/check_compute_matrix.py", "--json")

    matrix = {row["compute"]: row for row in result["matrix"]}
    assert set(matrix) == {"unit", "local-oss-spark", "classic", "connect", "serverless", "sdp"}
    assert matrix["unit"]["status"] == "ready"
    assert matrix["classic"]["live"] is True
    assert matrix["serverless"]["instrumentation"].startswith("Python Spark Connect")
    for row in matrix.values():
        assert row["command"]
        assert row["command_target_exists"] is True


def test_release_gate_manifest_files_exist_and_summary_is_ready():
    summary = _run_json("scripts/summarize_release_gates.py", "--json")

    gates = {gate["name"]: gate for gate in summary["gates"]}
    assert {"serverless", "serverless-forked", "simplest", "pure-autostart", "sdp", "cloudwatch"} <= set(gates)
    for gate in gates.values():
        assert gate["status"] == "ready"
        assert not gate["missing_files"]
        assert not gate["missing_contract"]
        assert gate["tasks"]
        assert gate["outputs"]
        assert gate["markers"]


def test_generated_config_reference_is_current():
    result = subprocess.run(
        [
            sys.executable,
            "scripts/generate_config_reference.py",
            "--check",
            "docs/generated/config-reference.md",
        ],
        cwd=PROJECT_DIR,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr or result.stdout


def test_optional_dependency_contract_keeps_heavy_runtime_deps_out_of_base_install():
    pyproject = tomllib.loads((PROJECT_DIR / "pyproject.toml").read_text())
    base_dependencies = "\n".join(pyproject["project"]["dependencies"])
    optional = pyproject["project"]["optional-dependencies"]

    for package in ("pyspark", "databricks-connect", "databricks-sdk", "databricks-zerobus-ingest-sdk"):
        assert package not in base_dependencies
    assert "opentelemetry-exporter-otlp-proto-http" in base_dependencies
    assert any(dep.startswith("pyspark") for dep in optional["spark"])
    assert any(dep.startswith("databricks-connect") for dep in optional["connect"])
    assert any(dep.startswith("opentelemetry-exporter-otlp-proto-grpc") for dep in optional["grpc"])
    assert any(dep.startswith("databricks-zerobus-ingest-sdk") for dep in optional["zerobus"])
    assert "pyspark-otel[grpc]" in optional_dependency_message(
        "gRPC endpoint validation",
        extra="grpc",
        packages=("grpcio",),
    )


def test_failure_injection_streaming_provider_rollback_attempts_all_unconfigures(monkeypatch):
    calls = []

    def fail_trace():
        calls.append("trace")
        raise RuntimeError("trace cleanup failed")

    monkeypatch.setattr("pyspark_otel.trace_export.unconfigure_trace_export", fail_trace)
    monkeypatch.setattr("pyspark_otel.log_export.unconfigure_log_export", lambda: calls.append("log"))
    monkeypatch.setattr("pyspark_otel.metric_export.unconfigure_metric_export", lambda: calls.append("metric"))

    streaming_providers_mod._set_streaming_local_providers(
        tracer_provider=object(),
        logger_provider=object(),
        meter_provider=object(),
    )

    streaming_mod._rollback_streaming_export_providers()

    assert calls == ["trace", "log", "metric"]
    assert streaming_providers_mod._streaming_tracer_provider is None
    assert streaming_providers_mod._streaming_logger_provider is None
    assert streaming_providers_mod._streaming_meter_provider is None


def test_failure_injection_http_validation_probe_classifies_auth_rejection(monkeypatch):
    def raise_forbidden(*_args, **_kwargs):
        raise HTTPError("http://collector/v1/traces", 403, "forbidden", hdrs=None, fp=None)

    monkeypatch.setattr("urllib.request.urlopen", raise_forbidden)
    monkeypatch.setattr(validation_mod, "_minimal_otlp_trace_probe_payload", lambda: b"probe")
    errors = []
    plan = SimpleNamespace(
        endpoint="http://collector",
        timeout=1,
        transport=SimpleNamespace(
            certificate_file="",
            client_key_file="",
            client_certificate_file="",
        ),
    )

    assert validation_mod._probe_otlp_http(plan, {}, "http://collector", errors) is False
    assert errors == ["Authentication rejected (HTTP 403). Check OAuth client ID and secret."]


def _run_json(*args):
    result = subprocess.run(
        [sys.executable, *args],
        cwd=PROJECT_DIR,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr or result.stdout
    return json.loads(result.stdout)
