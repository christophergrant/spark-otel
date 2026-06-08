"""Tests for the Databricks integration test runner."""

from __future__ import annotations

import scripts.run_databricks_tests as runner


def _stub_runner_environment(monkeypatch):
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "OTHER")
    monkeypatch.setattr(runner, "_read_databricks_profile", lambda profile: {"host": "https://dbc.example.com"})
    monkeypatch.setattr(runner, "_validate_profile", lambda profile, config: None)


def test_run_databricks_tests_release_gate_fails_when_classic_env_missing(monkeypatch, capsys):
    _stub_runner_environment(monkeypatch)
    for name in runner.CLASSIC_ENV_VARS:
        monkeypatch.delenv(name, raising=False)

    assert runner.main(["--dry-run", "--require-classic"]) == 2

    captured = capsys.readouterr()
    assert "Test mode: serverless-only" in captured.out
    assert "full Databricks release gate requires Classic cluster/table env vars" in captured.err


def test_run_databricks_tests_auto_mode_allows_serverless_only_dry_run(monkeypatch, capsys):
    _stub_runner_environment(monkeypatch)
    for name in runner.CLASSIC_ENV_VARS:
        monkeypatch.delenv(name, raising=False)

    assert runner.main(["--dry-run"]) == 0

    captured = capsys.readouterr()
    assert "Test mode: serverless-only" in captured.out
    assert "Classic cluster/table tests will skip" in captured.out


def test_run_databricks_tests_default_profile_does_not_invent_release_gate_env(monkeypatch, capsys):
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "DEFAULT")
    monkeypatch.setattr(runner, "_read_databricks_profile", lambda profile: {"host": "https://dbc.example.com"})
    monkeypatch.setattr(runner, "_validate_profile", lambda profile, config: None)
    for name in runner.CLASSIC_ENV_VARS:
        monkeypatch.delenv(name, raising=False)

    assert runner.main(["--dry-run", "--require-classic"]) == 2

    captured = capsys.readouterr()
    assert "Test mode: serverless-only" in captured.out
    assert "full Databricks release gate requires Classic cluster/table env vars" in captured.err


def test_run_databricks_tests_maps_explicit_release_env_to_python_export(monkeypatch):
    captured = {}
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "DEFAULT")
    monkeypatch.setenv("OTEL_TEST_CLUSTER_ID", "classic-cluster")
    monkeypatch.setenv("DATABRICKS_WAREHOUSE_ID", "warehouse")
    monkeypatch.setenv("OTEL_TEST_TRACES_TABLE", "main.otel.otel_spans")
    monkeypatch.setenv("OTEL_TEST_LOGS_TABLE", "main.otel.otel_logs")
    monkeypatch.setenv("OTEL_TEST_METRICS_TABLE", "main.otel.otel_metrics")
    monkeypatch.setattr(runner, "_read_databricks_profile", lambda profile: {"host": "https://dbc.example.com"})
    monkeypatch.setattr(runner, "_validate_profile", lambda profile, config: None)

    def fake_call(command, cwd, env):
        captured["command"] = command
        captured["env"] = env
        return 0

    monkeypatch.setattr(runner.subprocess, "call", fake_call)

    assert runner.main(["--skip-auth-check"]) == 0
    assert captured["env"]["DATABRICKS_CONFIG_PROFILE"] == "DEFAULT"
    assert captured["env"]["PYSPARK_OTEL_DATABRICKS_TRACES_TABLE"] == captured["env"]["OTEL_TEST_TRACES_TABLE"]
    assert captured["env"]["PYSPARK_OTEL_DATABRICKS_LOGS_TABLE"] == captured["env"]["OTEL_TEST_LOGS_TABLE"]
    assert captured["env"]["PYSPARK_OTEL_DATABRICKS_METRICS_TABLE"] == captured["env"]["OTEL_TEST_METRICS_TABLE"]
    assert captured["env"]["PYSPARK_OTEL_DATABRICKS_DESTINATION"] == "main.otel"
    assert captured["env"]["PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT"] == "https://dbc.example.com/api/2.0/otel"


def test_run_databricks_tests_uses_default_profile_when_unset(monkeypatch, capsys):
    monkeypatch.delenv("DATABRICKS_CONFIG_PROFILE", raising=False)
    monkeypatch.setattr(runner, "_read_databricks_profile", lambda profile: {"host": "https://dbc.example.com"})
    monkeypatch.setattr(runner, "_validate_profile", lambda profile, config: None)

    assert runner.main(["--dry-run"]) == 0

    captured = capsys.readouterr()
    assert "Databricks profile: DEFAULT" in captured.out


def test_run_databricks_tests_does_not_duplicate_explicit_pytest_target(monkeypatch):
    captured = {}
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "DEFAULT")
    monkeypatch.setattr(runner, "_read_databricks_profile", lambda profile: {"host": "https://dbc.example.com"})
    monkeypatch.setattr(runner, "_validate_profile", lambda profile, config: None)

    def fake_call(command, cwd, env):
        captured["command"] = command
        return 0

    monkeypatch.setattr(runner.subprocess, "call", fake_call)

    target = "tests/databricks/test_listener_e2e.py::TestListenerE2E::test_sql_query_produces_spans_in_traces_table"
    assert runner.main(["--skip-auth-check", "--", target, "-q"]) == 0

    command = captured["command"]
    assert command.count("tests/databricks") == 0
    assert command.count(target) == 1


def test_run_databricks_tests_compute_mode_connect_requires_classic_env(monkeypatch, capsys):
    _stub_runner_environment(monkeypatch)
    for name in runner.CLASSIC_ENV_VARS:
        monkeypatch.delenv(name, raising=False)

    assert runner.main(["--dry-run", "--compute-mode", "connect"]) == 2

    captured = capsys.readouterr()
    assert "Test mode: connect" in captured.out
    assert "full Databricks release gate requires Classic cluster/table env vars" in captured.err


def test_run_databricks_tests_compute_mode_serverless_targets_connect_integration(monkeypatch):
    captured = {}
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "OTHER")
    monkeypatch.setattr(runner, "_read_databricks_profile", lambda profile: {"host": "https://dbc.example.com"})
    monkeypatch.setattr(runner, "_validate_profile", lambda profile, config: None)

    def fake_call(command, cwd, env):
        captured["command"] = command
        return 0

    monkeypatch.setattr(runner.subprocess, "call", fake_call)

    assert runner.main(["--skip-auth-check", "--compute-mode", "serverless"]) == 0
    assert captured["command"].count("tests/databricks/test_connect_integration.py") == 1
    assert "tests/databricks/test_listener_e2e.py" not in captured["command"]
