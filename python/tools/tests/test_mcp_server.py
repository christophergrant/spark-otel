"""Tests for pyspark_otel_tools.mcp_server."""

from __future__ import annotations

import sys
from types import ModuleType

import pyspark_otel_tools.mcp_server as mcp_server_mod
import pytest
from pyspark_otel_tools.telemetry_query import TelemetryQueryConfig

from pyspark_otel.config import DatabricksTables


class _FakeFastMCP:
    def __init__(self, name: str):
        self.name = name
        self.tools: dict[str, object] = {}

    def tool(self):
        def decorator(fn):
            self.tools[fn.__name__] = fn
            return fn

        return decorator


class _RecordingService:
    def __init__(self):
        self.calls: list[tuple[str, dict[str, object]]] = []
        self.failures: dict[str, Exception] = {}

    def _record(self, name: str, kwargs: dict[str, object]):
        self.calls.append((name, kwargs))
        failure = self.failures.get(name)
        if failure is not None:
            raise failure

    def describe_databricks_run(self, **kwargs):
        self._record("describe_databricks_run", kwargs)
        return {"kind": "describe", "filters": kwargs}

    def draft_databricks_run_rca(self, **kwargs):
        self._record("draft_databricks_run_rca", kwargs)
        return {"kind": "draft", "filters": kwargs}

    def top_spill_jobs(self, **kwargs):
        self._record("top_spill_jobs", kwargs)
        return {"kind": "spill", "filters": kwargs}

    def recent_error_logs(self, **kwargs):
        self._record("recent_error_logs", kwargs)
        return ([{"message": "boom"}], ["note"])


@pytest.fixture
def fake_fastmcp(monkeypatch):
    mcp_module = ModuleType("mcp")
    server_module = ModuleType("mcp.server")
    fastmcp_module = ModuleType("mcp.server.fastmcp")
    fastmcp_module.FastMCP = _FakeFastMCP
    mcp_module.server = server_module
    server_module.fastmcp = fastmcp_module

    monkeypatch.setitem(sys.modules, "mcp", mcp_module)
    monkeypatch.setitem(sys.modules, "mcp.server", server_module)
    monkeypatch.setitem(sys.modules, "mcp.server.fastmcp", fastmcp_module)


def _config(**overrides) -> TelemetryQueryConfig:
    return TelemetryQueryConfig(
        warehouse_id="wh-123",
        host="https://example.cloud.databricks.com",
        profile="TEST",
        tables=DatabricksTables(
            traces="main.otel.otel_spans",
            logs="main.otel.otel_logs",
            metrics="main.otel.otel_metrics",
        ),
        default_days=14,
        max_days=21,
        max_limit=5,
        **overrides,
    )


def test_build_server_uses_config_defaults_and_caps(monkeypatch, fake_fastmcp):
    service = _RecordingService()
    monkeypatch.setattr(mcp_server_mod, "OtelTelemetryQueryService", lambda config, executor: service)

    server = mcp_server_mod.build_server(_config(), executor=object())
    result = server.tools["describe_databricks_run"](job_id="123")

    assert result["kind"] == "describe"
    assert service.calls == [
        (
            "describe_databricks_run",
            {
                "job_id": "123",
                "run_id": "",
                "days": 14,
                "include_logs": True,
                "limit": 5,
            },
        )
    ]


def test_build_server_caps_explicit_days_and_limits(monkeypatch, fake_fastmcp):
    service = _RecordingService()
    monkeypatch.setattr(mcp_server_mod, "OtelTelemetryQueryService", lambda config, executor: service)

    server = mcp_server_mod.build_server(_config(), executor=object())
    result = server.tools["top_spill_jobs"](job_id="123", run_id="456", days=999, limit=999)

    assert result["kind"] == "spill"
    assert service.calls == [
        (
            "top_spill_jobs",
            {
                "days": 21,
                "limit": 5,
                "job_id": "123",
                "run_id": "456",
            },
        )
    ]


def test_build_server_returns_validation_errors_directly(monkeypatch, fake_fastmcp):
    service = _RecordingService()
    monkeypatch.setattr(mcp_server_mod, "OtelTelemetryQueryService", lambda config, executor: service)

    server = mcp_server_mod.build_server(_config(), executor=object())
    result = server.tools["describe_databricks_run"](job_id="abc")

    assert result == {"error": "job_id must be numeric, got: 'abc'"}
    assert service.calls == []


def test_build_server_returns_generic_error_for_backend_failures(monkeypatch, fake_fastmcp):
    service = _RecordingService()
    service.failures["recent_error_logs"] = RuntimeError("backend down")
    monkeypatch.setattr(mcp_server_mod, "OtelTelemetryQueryService", lambda config, executor: service)

    server = mcp_server_mod.build_server(_config(), executor=object())
    result = server.tools["recent_error_logs"](job_id="123")

    assert result == {"error": "Query failed. Check server logs for details."}


def test_main_passes_stdio_transport_when_supported(monkeypatch):
    calls: list[str | None] = []

    class _Server:
        def run(self, transport=None):
            calls.append(transport)

    monkeypatch.setattr(mcp_server_mod, "_parse_args", lambda argv: object())
    monkeypatch.setattr(mcp_server_mod, "_config_from_args", lambda args: _config())
    monkeypatch.setattr(mcp_server_mod, "build_server", lambda config: _Server())

    assert mcp_server_mod.main([]) == 0
    assert calls == ["stdio"]


def test_main_does_not_mask_server_typeerrors(monkeypatch):
    class _Server:
        def run(self, transport=None):
            raise TypeError("server bug")

    monkeypatch.setattr(mcp_server_mod, "_parse_args", lambda argv: object())
    monkeypatch.setattr(mcp_server_mod, "_config_from_args", lambda args: _config())
    monkeypatch.setattr(mcp_server_mod, "build_server", lambda config: _Server())

    with pytest.raises(TypeError, match="server bug"):
        mcp_server_mod.main([])
