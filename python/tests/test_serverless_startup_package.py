"""Tests for the Databricks Serverless startup companion package."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

_STARTUP_PACKAGE_DIR = (
    Path(__file__).resolve().parents[1] / "packages" / "databricks_serverless_startup"
)
_STARTUP_MODULE_PATH = _STARTUP_PACKAGE_DIR / "databricks_serverless_otel_startup.py"
_STARTUP_PTH_PATH = _STARTUP_PACKAGE_DIR / "databricks_serverless_otel_startup.pth"


def _load_startup_module(
    monkeypatch,
    *,
    disabled: bool,
    databricks_runtime: bool = True,
    explicit_enabled: bool = False,
    install_error: Exception | None = None,
):
    calls: list[dict] = []
    fake_pyspark_otel = ModuleType("pyspark_otel")
    fake_startup = ModuleType("pyspark_otel.startup")

    def install(**kwargs):
        calls.append(kwargs)
        if install_error is not None:
            raise install_error

    fake_pyspark_otel.startup = fake_startup
    fake_startup.install = install

    monkeypatch.setitem(sys.modules, "pyspark_otel", fake_pyspark_otel)
    monkeypatch.setitem(sys.modules, "pyspark_otel.startup", fake_startup)
    monkeypatch.delenv("PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED", raising=False)
    monkeypatch.delenv("PYSPARK_OTEL_SERVERLESS_STARTUP_ENABLED", raising=False)
    for key in (
        "DATABRICKS_RUNTIME_VERSION",
        "DATABRICKS_RUNTIME_ENVIRONMENT",
        "DATABRICKS_CLUSTER_ID",
        "DATABRICKS_WORKSPACE_ID",
        "DATABRICKS_SERVERLESS_ENV_ID",
        "DB_IS_DRIVER",
    ):
        monkeypatch.delenv(key, raising=False)
    if disabled:
        monkeypatch.setenv("PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED", "1")
    if databricks_runtime:
        monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "15.4")
    if explicit_enabled:
        monkeypatch.setenv("PYSPARK_OTEL_SERVERLESS_STARTUP_ENABLED", "1")

    spec = importlib.util.spec_from_file_location(
        "_test_databricks_serverless_otel_startup",
        _STARTUP_MODULE_PATH,
    )
    assert spec is not None and spec.loader is not None

    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, calls


def test_companion_module_installs_startup_hooks_when_enabled(monkeypatch):
    module, calls = _load_startup_module(monkeypatch, disabled=False)

    assert calls == [{}]
    assert module._startup_disabled() is False
    assert module._startup_allowed() is True


def test_companion_module_is_inert_outside_databricks_unless_enabled(monkeypatch):
    module, calls = _load_startup_module(monkeypatch, disabled=False, databricks_runtime=False)

    assert calls == []
    assert module._startup_allowed() is False


def test_companion_module_can_be_explicitly_enabled_outside_databricks(monkeypatch):
    module, calls = _load_startup_module(
        monkeypatch,
        disabled=False,
        databricks_runtime=False,
        explicit_enabled=True,
    )

    assert calls == [{}]
    assert module._startup_allowed() is True


def test_companion_module_respects_kill_switch(monkeypatch):
    module, calls = _load_startup_module(monkeypatch, disabled=True)

    assert calls == []
    assert module._startup_disabled() is True


def test_companion_module_does_not_raise_when_install_fails(monkeypatch):
    module, calls = _load_startup_module(monkeypatch, disabled=False, install_error=RuntimeError("boom"))

    assert calls == [{}]
    assert "RuntimeError: boom" in module._LAST_STARTUP_ERROR


def test_companion_module_passes_optional_config_module_kwargs(monkeypatch):
    config_module = ModuleType("databricks_serverless_otel_startup_config")
    config_module.INSTALL_KWARGS = {
        "destination": "main.otel",
        "service_name": "serverless-auto",
        "validation": "raise",
        "export_interval_millis": 250,
    }
    monkeypatch.setitem(
        sys.modules,
        "databricks_serverless_otel_startup_config",
        config_module,
    )

    module, calls = _load_startup_module(monkeypatch, disabled=False)

    assert calls == [
        {
            "destination": "main.otel",
            "service_name": "serverless-auto",
            "validation": "raise",
            "export_interval_millis": 250,
        }
    ]
    assert module._load_install_kwargs()["destination"] == "main.otel"


def test_companion_pth_imports_startup_module():
    assert _STARTUP_PTH_PATH.read_text(encoding="utf-8").strip() == (
        "import databricks_serverless_otel_startup"
    )
