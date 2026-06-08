from __future__ import annotations

import argparse
import importlib.util
import sys
from pathlib import Path

_SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "run_serverless_release_gate.py"
_SPEC = importlib.util.spec_from_file_location("run_serverless_release_gate", _SCRIPT_PATH)
assert _SPEC is not None and _SPEC.loader is not None
release_gate_runner = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = release_gate_runner
_SPEC.loader.exec_module(release_gate_runner)


def test_parse_gates_defaults_to_serverless():
    assert release_gate_runner._parse_gates("") == ("serverless",)


def test_parse_gates_all_expands_all_bundle_jobs():
    assert release_gate_runner._parse_gates("all") == (
        "serverless",
        "serverless-forked",
        "simplest",
        "pure-autostart",
        "sdp",
    )


def test_parse_gates_accepts_simplest_e2e_gate():
    assert release_gate_runner._parse_gates("simplest") == ("simplest",)


def test_parse_gates_accepts_cloudwatch_gate_without_adding_it_to_all():
    assert release_gate_runner._parse_gates("cloudwatch") == ("cloudwatch",)
    assert "cloudwatch" not in release_gate_runner._parse_gates("all")


def test_release_gate_job_params_include_external_options_and_cleanup():
    args = argparse.Namespace(
        catalog="main",
        verify_timeout_seconds=30.0,
        verify_poll_seconds=0.5,
        fail_fast_max_seconds=7.0,
        pure_autostart_export_interval_millis=250,
        pure_autostart_endpoint="",
        cleanup_on_success=True,
        external_endpoint=" https://collector.example.com/otel ",
        external_protocol=" grpc ",
    )

    params = release_gate_runner._release_gate_job_params(
        args,
        schema_name="otel_release_gate_rc1",
        release_id="rc1",
    )

    assert params == {
        "catalog": "main",
        "schema": "otel_release_gate_rc1",
        "traces_table": "otel_spans_release_gate_v2",
        "logs_table": "otel_logs_release_gate_v2",
        "metrics_table": "otel_metrics_release_gate_v2",
        "release_id": "rc1",
        "verify_timeout_seconds": "30.0",
        "verify_poll_seconds": "0.5",
        "fail_fast_max_seconds": "7.0",
        "cleanup_on_success": "true",
        "external_endpoint": "https://collector.example.com/otel",
        "external_protocol": "grpc",
    }


def test_cloudwatch_gate_job_params_require_service_credential():
    args = argparse.Namespace(
        catalog="main",
        verify_timeout_seconds=30.0,
        verify_poll_seconds=0.5,
        fail_fast_max_seconds=7.0,
        cleanup_on_success=False,
        external_endpoint="",
        external_protocol="",
        cloudwatch_service_credential="",
        cloudwatch_region="us-west-2",
        cloudwatch_log_group="/databricks/pyspark-otel/aws-sandbox",
        cloudwatch_log_stream="",
    )

    try:
        release_gate_runner._cloudwatch_gate_job_params(
            args,
            schema_name="otel_release_gate_rc1",
            release_id="rc1",
        )
    except RuntimeError as exc:
        assert "--cloudwatch-service-credential" in str(exc)
    else:
        raise AssertionError("cloudwatch gate should require a service credential")


def test_cloudwatch_gate_job_params_include_cloudwatch_options():
    args = argparse.Namespace(
        catalog="main",
        verify_timeout_seconds=30.0,
        verify_poll_seconds=0.5,
        fail_fast_max_seconds=7.0,
        cleanup_on_success=False,
        external_endpoint="",
        external_protocol="",
        cloudwatch_service_credential=" sandbox-credential ",
        cloudwatch_region=" us-west-2 ",
        cloudwatch_log_group=" /databricks/test ",
        cloudwatch_log_stream="",
    )

    params = release_gate_runner._cloudwatch_gate_job_params(
        args,
        schema_name="otel_release_gate_rc1",
        release_id="rc1",
    )

    assert params["cloudwatch_service_credential"] == "sandbox-credential"
    assert params["cloudwatch_region"] == "us-west-2"
    assert params["cloudwatch_log_group"] == "/databricks/test"
    assert params["cloudwatch_log_stream"] == "release-gate-rc1"


def test_cloudwatch_submit_payload_uses_serverless_environment_and_base_parameters():
    params = {
        "catalog": "main",
        "schema": "otel_release_gate_rc1",
        "traces_table": "otel_spans_release_gate_v2",
        "logs_table": "otel_logs_release_gate_v2",
        "metrics_table": "otel_metrics_release_gate_v2",
        "release_id": "rc1",
        "verify_timeout_seconds": "30.0",
        "verify_poll_seconds": "0.5",
        "fail_fast_max_seconds": "7.0",
        "cleanup_on_success": "false",
        "cloudwatch_service_credential": "sandbox-credential",
        "cloudwatch_region": "us-west-2",
        "cloudwatch_log_group": "/databricks/test",
        "cloudwatch_log_stream": "release-gate-rc1",
    }

    payload = release_gate_runner._cloudwatch_submit_payload(
        workspace_dir="/Workspace/Users/user@example.com/.bundle/pyspark-otel/direct/cloudwatch-rc1",
        artifact_volume_path="/Volumes/main/artifacts/wheels/",
        pyspark_wheel_name="pyspark_otel-0.1.0-py3-none-any.whl",
        params=params,
    )

    assert payload["tasks"] == [
        {
            "task_key": "cloudwatch_logs",
            "notebook_task": {
                "notebook_path": (
                    "/Workspace/Users/user@example.com/.bundle/pyspark-otel/direct/cloudwatch-rc1"
                    "/src/15_cloudwatch_logs.py"
                ),
                "base_parameters": params,
            },
            "environment_key": "serverless_cloudwatch",
        }
    ]
    assert payload["environments"] == [
        {
            "environment_key": "serverless_cloudwatch",
            "spec": {
                "client": "4",
                "dependencies": [
                    "/Volumes/main/artifacts/wheels/pyspark_otel-0.1.0-py3-none-any.whl",
                    "opentelemetry-exporter-otlp-proto-http",
                    "boto3>=1.34,<2",
                ],
            },
        }
    ]


def test_simplest_gate_job_params_use_default_destination_tables():
    args = argparse.Namespace(
        catalog="main",
        verify_timeout_seconds=30.0,
        verify_poll_seconds=0.5,
        fail_fast_max_seconds=7.0,
        pure_autostart_export_interval_millis=250,
        pure_autostart_endpoint="",
        cleanup_on_success=False,
        external_endpoint="",
        external_protocol="",
    )

    params = release_gate_runner._simplest_gate_job_params(
        args,
        schema_name="otel_simplest_e2e",
        release_id="rc1",
    )

    assert params["traces_table"] == "otel_spans"
    assert params["logs_table"] == "otel_logs"
    assert params["metrics_table"] == "otel_metrics"


def test_simplest_gate_requires_jvm_listener_jar():
    assert release_gate_runner._needs_jvm_listener_jar(("simplest",)) is True
    assert release_gate_runner._needs_jvm_listener_jar(("serverless", "sdp")) is False


def test_bundle_target_args_defaults_to_direct_target():
    assert release_gate_runner._bundle_target_args("direct") == ["--target", "direct"]
    assert release_gate_runner._bundle_target_args("") == []


def test_bundle_env_defaults_to_direct_engine(monkeypatch):
    monkeypatch.delenv("DATABRICKS_BUNDLE_ENGINE", raising=False)

    env = release_gate_runner._bundle_env()

    assert env["DATABRICKS_BUNDLE_ENGINE"] == "direct"


def test_workspace_otlp_endpoint_prefers_existing_env(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com/")

    assert release_gate_runner._workspace_otlp_endpoint("unused") == "https://workspace.example.com/api/2.0/otel"


def test_secret_reference_uses_databricks_template_syntax():
    assert (
        release_gate_runner._secret_reference("pyspark-otel-release-gate", "classic-oauth-client-secret")
        == "{{secrets/pyspark-otel-release-gate/classic-oauth-client-secret}}"
    )


def test_build_env_disables_native_tls_by_default(monkeypatch):
    monkeypatch.delenv("UV_NATIVE_TLS", raising=False)

    env = release_gate_runner._build_env()

    assert env["UV_NATIVE_TLS"] == "false"


def test_build_env_can_embed_startup_config(monkeypatch):
    monkeypatch.delenv("PYSPARK_OTEL_SERVERLESS_STARTUP_BUILD_CONFIG_JSON", raising=False)

    env = release_gate_runner._build_env({"destination": "main.otel", "validation": "raise"})

    assert env["UV_NATIVE_TLS"] == "false"
    assert env["PYSPARK_OTEL_SERVERLESS_STARTUP_BUILD_CONFIG_JSON"] == (
        '{"destination": "main.otel", "validation": "raise"}'
    )


def test_pure_autostart_startup_config_bakes_destination_and_validation():
    args = argparse.Namespace(
        catalog="main",
        pure_autostart_endpoint=" https://workspace.example.com/api/2.0/otel ",
        pure_autostart_export_interval_millis=250,
    )

    config = release_gate_runner._pure_autostart_startup_config(
        args,
        schema_name="otel_release_gate_rc1",
        release_id="rc1",
    )

    assert config == {
        "destination": "main.otel_release_gate_rc1",
        "service_name": "pyspark-otel-release-gate-pure_autostart-rc1",
        "validation": "raise",
        "export_interval_millis": 250,
        "endpoint": "https://workspace.example.com/api/2.0/otel",
    }
