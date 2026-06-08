from __future__ import annotations

import io
import json
import logging
import subprocess
import sys
import urllib.error

import pyspark_otel._export_auth as auth
from pyspark_otel.config import OtlpTransportConfig


def test_redact_log_text_scrubs_sensitive_pairs_and_urls():
    redacted = auth._redact_log_text(
        "token=abc client_secret='s3cr3t' url=https://user:pass@example.com/path?token=abc&branch=main"
    )

    assert "abc" not in redacted
    assert "s3cr3t" not in redacted
    assert "user:pass" not in redacted
    assert "[REDACTED]" in redacted


def test_sdk_config_detection_logs_suppressed_failures(monkeypatch, caplog):
    class _BadConfig:
        def __init__(self, **_kwargs):
            raise RuntimeError("sdk plugin broke")

    monkeypatch.setitem(sys.modules, "databricks", type("Dbx", (), {})())
    monkeypatch.setitem(sys.modules, "databricks.sdk", type("Sdk", (), {})())
    monkeypatch.setitem(
        sys.modules,
        "databricks.sdk.config",
        type("ConfigModule", (), {"Config": _BadConfig})(),
    )

    with caplog.at_level(logging.DEBUG, logger="pyspark.otel.export_auth"):
        assert auth._databricks_sdk_config() is None

    assert "Failed to create Databricks SDK config" in caplog.text


def test_env_file_value_parses_simple_environment_file(tmp_path):
    env_file = tmp_path / "environment"
    env_file.write_text(
        """
        # ignored
        OTHER=value
        DATABRICKS_HOST='https://workspace.example.com'
        """,
        encoding="utf-8",
    )

    assert auth._env_file_value("DATABRICKS_HOST", str(env_file)) == "https://workspace.example.com"
    assert auth._env_file_value("MISSING", str(env_file)) == ""
    assert auth._env_file_value("DATABRICKS_HOST", str(tmp_path / "missing")) == ""


def test_runtime_host_prefers_conf_env_file_context_and_sdk(monkeypatch, tmp_path):
    def conf_getter(_spark, key, default=""):
        if key == "spark.databricks.workspaceUrl":
            return "https://conf.example.com/"
        return default

    assert auth.detect_runtime_workspace_host(object(), conf_getter=conf_getter) == "https://conf.example.com"

    monkeypatch.setenv("DATABRICKS_HOST", "https://env.example.com/")
    assert auth.detect_runtime_workspace_host(None) == "https://env.example.com"

    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    monkeypatch.setattr(
        auth,
        "_env_file_value",
        lambda key: "https://file.example.com/" if key == "DATABRICKS_HOST" else "",
    )
    assert auth.detect_runtime_workspace_host(None) == "https://file.example.com"

    class _OptionalValue:
        def get(self):
            return "https://ctx.example.com/"

    class _Context:
        def apiUrl(self):
            return _OptionalValue()

    monkeypatch.setattr(auth, "_env_file_value", lambda key: "")
    monkeypatch.setattr(auth, "_dbutils_context", lambda: _Context())
    assert auth.detect_runtime_workspace_host(None) == "https://ctx.example.com"

    monkeypatch.setattr(auth, "_dbutils_context", lambda: None)
    monkeypatch.setattr(auth, "_databricks_sdk_config", lambda profile="": type("Cfg", (), {"host": "https://sdk.example.com/"})())
    assert auth.detect_runtime_workspace_host(None, profile="DEFAULT") == "https://sdk.example.com"


def test_runtime_bearer_token_prefers_conf_env_file_context_and_sdk(monkeypatch):
    def conf_getter(_spark, key, default=""):
        if key == "spark.databricks.token":
            return "conf-token"
        return default

    assert auth.detect_runtime_bearer_token(object(), conf_getter=conf_getter) == "conf-token"

    monkeypatch.setenv("DATABRICKS_TOKEN", "env-token")
    assert auth.detect_runtime_bearer_token(None) == "env-token"

    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.setattr(auth, "_databricks_runtime_token_file", lambda: "file-token")
    assert auth.detect_runtime_bearer_token(None) == "file-token"

    class _OptionalValue:
        def get(self):
            return "ctx-token"

    class _Context:
        def apiToken(self):
            return _OptionalValue()

    monkeypatch.setattr(auth, "_databricks_runtime_token_file", lambda: "")
    monkeypatch.setattr(auth, "_dbutils_context", lambda: _Context())
    assert auth.detect_runtime_bearer_token(None) == "ctx-token"

    monkeypatch.setattr(auth, "_dbutils_context", lambda: None)
    monkeypatch.setattr(
        auth,
        "_databricks_sdk_config",
        lambda profile="": type("Cfg", (), {"authenticate": lambda self: {"Authorization": "Bearer sdk-token"}})(),
    )
    assert auth.detect_runtime_bearer_token(None, profile="DEFAULT") == "sdk-token"

    monkeypatch.setattr(
        auth,
        "_databricks_sdk_config",
        lambda profile="": type("Cfg", (), {"authenticate": lambda self: {"Authorization": "Basic abc"}})(),
    )
    assert auth.detect_runtime_bearer_token(None, profile="DEFAULT") == ""


def test_runtime_token_file_reads_only_nonempty_strings(monkeypatch):
    real_open = open

    def fake_open(path, *args, **kwargs):
        if path == "/var/lib/databricks/secrets/.databricks-token":
            return io.StringIO(" token-from-file \n")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr("builtins.open", fake_open)

    assert auth._databricks_runtime_token_file() == "token-from-file"


def test_oauth_token_acquisition_handles_invalid_endpoint_empty_body_and_success(monkeypatch):
    assert auth.acquire_oauth_token_with_expiry("not-a-url", "cid", "secret") == (None, 0)

    class _Response:
        def __init__(self, payload):
            self._payload = payload

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def read(self):
            return json.dumps(self._payload).encode("utf-8")

    requests = []
    responses = iter([_Response({}), _Response({"access_token": "tok", "expires_in": 7200})])

    def fake_urlopen(req, timeout):
        requests.append(
            {
                "url": req.full_url,
                "auth": req.get_header("Authorization"),
                "content_type": req.get_header("Content-Type"),
                "body": req.data.decode("utf-8"),
                "timeout": timeout,
            }
        )
        return next(responses)

    monkeypatch.setattr(auth.urllib.request, "urlopen", fake_urlopen)

    assert auth.acquire_oauth_token_with_expiry("https://workspace.example.com/api/2.0/otel", "cid", "secret") == (
        None,
        0,
    )
    assert auth.acquire_oauth_token(
        "https://workspace.example.com/api/2.0/otel",
        "cid",
        "secret",
        token_url="https://issuer.example.com/token",
        scopes="sql offline_access",
    ) == "tok"
    assert requests[0]["url"] == "https://workspace.example.com/oidc/v1/token"
    assert requests[1]["url"] == "https://issuer.example.com/token"
    assert requests[1]["body"] == "grant_type=client_credentials&scope=sql+offline_access"


def test_oauth_token_url_derived_from_grpc_endpoint_uses_https(monkeypatch):
    class _Response:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def read(self):
            return json.dumps({"access_token": "tok", "expires_in": 3600}).encode("utf-8")

    captured = {}

    def fake_urlopen(req, timeout):
        captured["url"] = req.full_url
        return _Response()

    monkeypatch.setattr(auth.urllib.request, "urlopen", fake_urlopen)

    assert auth.acquire_oauth_token_with_expiry("grpc://workspace.example.com:4317", "cid", "secret") == (
        "tok",
        3600,
    )
    assert captured["url"] == "https://workspace.example.com:4317/oidc/v1/token"


def test_oauth_token_acquisition_retries_then_returns_none(monkeypatch):
    attempts = []
    monkeypatch.setattr(auth.time if hasattr(auth, "time") else auth, "sleep", lambda _seconds: None, raising=False)
    monkeypatch.setattr("time.sleep", lambda _seconds: None)

    def fake_urlopen(_req, timeout=None):
        attempts.append(1)
        raise urllib.error.URLError("token=secret-token")

    monkeypatch.setattr(auth.urllib.request, "urlopen", fake_urlopen)

    assert auth.acquire_oauth_token_with_expiry("https://workspace.example.com/api/2.0/otel", "cid", "secret") == (
        None,
        0,
    )
    assert len(attempts) == 3


def test_oauth_token_acquisition_uses_transport_ca_bundle(monkeypatch, tmp_path):
    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("ca", encoding="utf-8")
    context = object()
    captured = {}

    class _Response:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def read(self):
            return json.dumps({"access_token": "tok", "expires_in": 3600}).encode("utf-8")

    def fake_create_default_context(*, cafile=None):
        captured["cafile"] = cafile
        return context

    def fake_urlopen(req, timeout, **kwargs):
        captured["url"] = req.full_url
        captured["timeout"] = timeout
        captured["context"] = kwargs.get("context")
        return _Response()

    monkeypatch.setattr("ssl.create_default_context", fake_create_default_context)
    monkeypatch.setattr(auth.urllib.request, "urlopen", fake_urlopen)

    assert auth.acquire_oauth_token_with_expiry(
        "https://workspace.example.com/api/2.0/otel",
        "cid",
        "secret",
        transport=OtlpTransportConfig(certificate_file=str(ca_file)),
    ) == ("tok", 3600)
    assert captured["cafile"] == str(ca_file)
    assert captured["context"] is context


def test_auth_header_provider_passes_transport_to_oauth_fetcher(tmp_path):
    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("ca", encoding="utf-8")
    captured = {}

    def fetch_token(*_args, **kwargs):
        captured["transport"] = kwargs.get("transport")
        return "oauth-token", 3600

    provider = auth.AuthHeaderProvider(
        None,
        "https://workspace.example.com/api/2.0/otel",
        mode="oauth",
        client_id="cid",
        client_secret="secret",
        oauth_token_fetcher=fetch_token,
        transport=OtlpTransportConfig(certificate_file=str(ca_file)),
    )

    assert provider.headers()["Authorization"] == "Bearer oauth-token"
    assert captured["transport"].certificate_file == str(ca_file)


def test_auth_header_provider_does_not_hold_lock_while_fetching_oauth_token():
    observed = []
    holder = {}

    def fetch_token(*_args, **_kwargs):
        provider = holder["provider"]
        acquired = provider._lock.acquire(blocking=False)
        if acquired:
            provider._lock.release()
        observed.append(acquired)
        return "oauth-token", 3600

    provider = auth.AuthHeaderProvider(
        None,
        "https://workspace.example.com/api/2.0/otel",
        mode="oauth",
        client_id="cid",
        client_secret="secret",
        oauth_token_fetcher=fetch_token,
    )
    holder["provider"] = provider

    assert provider.headers()["Authorization"] == "Bearer oauth-token"
    assert observed == [True]


def test_oauth_failure_logs_status_without_exception_message(monkeypatch, caplog):
    class _HTTPError(urllib.error.HTTPError):
        def __str__(self):
            return "token_url=https://user:pass@example.com/token?client_secret=secret"

    monkeypatch.setattr("time.sleep", lambda _seconds: None)

    def fake_urlopen(*_args, **_kwargs):
        raise _HTTPError("https://issuer.example.com/token", 401, "Unauthorized", None, None)

    monkeypatch.setattr(auth.urllib.request, "urlopen", fake_urlopen)
    caplog.set_level("WARNING", logger="pyspark.otel.export_auth")

    assert auth.acquire_oauth_token_with_expiry(
        "https://user:pass@workspace.example.com/api/2.0/otel?token=query-secret",
        "cid",
        "secret",
    ) == (None, 0)

    rendered = "\n".join(record.getMessage() for record in caplog.records)
    assert "HTTPError status=401" in rendered
    assert "user:pass" not in rendered
    assert "query-secret" not in rendered
    assert "client_secret" not in rendered


def test_auth_header_provider_caches_refreshes_early_and_falls_back_to_final_token(monkeypatch):
    clock = iter([1000, 4539, 4540])
    monkeypatch.setattr("time.time", lambda: next(clock))
    tokens = iter([("first", 3600), ("second", 3600)])

    provider = auth.AuthHeaderProvider(
        None,
        "https://workspace.example.com/api/2.0/otel",
        mode="oauth",
        client_id="cid",
        client_secret="secret",
        oauth_token_fetcher=lambda *args, **kwargs: next(tokens),
    )

    assert provider.headers()["Authorization"] == "Bearer first"
    assert provider.headers()["Authorization"] == "Bearer first"
    assert provider.headers()["Authorization"] == "Bearer second"

    fallback_provider = auth.AuthHeaderProvider(
        None,
        "https://workspace.example.com/api/2.0/otel",
        mode="custom",
        static_headers={"x-api-key": "abc"},
        final_bearer_token_getter=lambda: "runtime-token",
    )
    assert fallback_provider.headers() == {"x-api-key": "abc", "Authorization": "Bearer runtime-token"}


def test_auth_header_provider_does_not_cache_short_lived_oauth_tokens(monkeypatch):
    clock = iter([1000, 1010])
    monkeypatch.setattr("time.time", lambda: next(clock))
    tokens = iter([("first", 60), ("second", 60)])

    provider = auth.AuthHeaderProvider(
        None,
        "https://workspace.example.com/api/2.0/otel",
        mode="oauth",
        client_id="cid",
        client_secret="secret",
        oauth_token_fetcher=lambda *args, **kwargs: next(tokens),
    )

    assert provider.headers()["Authorization"] == "Bearer first"
    assert provider.headers()["Authorization"] == "Bearer second"


def test_oauth_cache_ttl_boundary_is_contiguous():
    assert auth._oauth_cache_ttl_seconds(60) == 0.0
    assert auth._oauth_cache_ttl_seconds(61) == 1.0
    assert auth._oauth_cache_ttl_seconds(3600) == 3540.0


def test_auth_header_provider_native_errors_and_missing_oauth_do_not_raise():
    native_provider = auth.AuthHeaderProvider(
        None,
        "https://workspace.example.com/api/2.0/otel",
        mode="native",
        native_headers_getter=lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("no auth")),
    )
    assert native_provider.headers() == {}

    oauth_provider = auth.AuthHeaderProvider(
        None,
        "https://workspace.example.com/api/2.0/otel",
        mode="oauth",
        client_id="cid",
        client_secret="secret",
        oauth_token_fetcher=lambda *args, **kwargs: (None, 0),
    )
    assert oauth_provider.headers() == {}


def test_sdk_auth_headers_tries_sdk_callable_then_cli(monkeypatch):
    class _Config:
        calls = []

        def __init__(self, **kwargs):
            self.calls.append(kwargs)

        def authenticate(self):
            return lambda _request: {"Authorization": "Bearer sdk-token"}

    monkeypatch.setattr(auth, "databricks_cli_auth_headers", lambda **kwargs: {})
    monkeypatch.setitem(__import__("sys").modules, "databricks", type("Dbx", (), {})())
    monkeypatch.setitem(__import__("sys").modules, "databricks.sdk", type("Sdk", (), {})())
    monkeypatch.setitem(
        __import__("sys").modules,
        "databricks.sdk.config",
        type("ConfigModule", (), {"Config": _Config})(),
    )

    assert auth.sdk_auth_headers("https://workspace.example.com/api/2.0/otel", profile="DEFAULT") == {
        "Authorization": "Bearer sdk-token"
    }
    assert _Config.calls[0] == {"profile": "DEFAULT", "host": "https://workspace.example.com"}


def test_databricks_cli_auth_headers_success_and_failure(monkeypatch):
    def fake_success(args, check, capture_output, text, timeout):
        return subprocess.CompletedProcess(
            args=args,
            returncode=0,
            stdout=json.dumps({"access_token": "cli-token", "token_type": "bearer"}),
            stderr="",
        )

    monkeypatch.setattr(auth.subprocess, "run", fake_success)
    assert auth.databricks_cli_auth_headers(profile="DEFAULT") == {"Authorization": "Bearer cli-token"}

    monkeypatch.setattr(
        auth.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(args=args, returncode=1, stdout="", stderr="bad"),
    )
    assert auth.databricks_cli_auth_headers(host="https://workspace.example.com") == {}

    monkeypatch.setattr(
        auth.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(args=args, returncode=0, stdout="{bad json", stderr=""),
    )
    assert auth.databricks_cli_auth_headers() == {}
