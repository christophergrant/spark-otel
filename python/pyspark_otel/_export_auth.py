"""Auth helpers shared across export configuration entrypoints."""

from __future__ import annotations

import base64
import json
import logging
import os
import re
import subprocess
import threading
import urllib.parse
import urllib.request
from collections.abc import Mapping
from typing import Any, cast

logger = logging.getLogger("pyspark.otel.export_auth")

AUTO_AUTH_PRECEDENCE = ("oauth", "bearer", "basic", "native")

_SENSITIVE_TEXT_RE = re.compile(
    r"""
    (?P<prefix>
        (?:authorization|bearer|client[\s_.-]*secret|password|passwd|token|api[\s_.-]*key|secret)
        [\w.\-]{0,80}
        \s*(?:=|:)\s*
    )
    (?P<value>
        Basic\s+[A-Za-z0-9+/=._~-]+|
        Bearer\s+[A-Za-z0-9._~+/=-]+|
        '[^']*'|
        "[^"]*"|
        [^\s,;)]+
    )
    """,
    re.IGNORECASE | re.VERBOSE,
)
_URL_TEXT_RE = re.compile(r"https?://[^\s,;)]+", re.IGNORECASE)


def _clean_runtime_string(value) -> str:
    return value.strip() if isinstance(value, str) and value.strip() else ""


def _redact_log_text(value) -> str:
    text = str(value)
    text = _SENSITIVE_TEXT_RE.sub(lambda match: f"{match.group('prefix')}[REDACTED]", text)
    if "://" not in text:
        return text
    try:
        from pyspark_otel.telemetry_policy import sanitize_telemetry_value

        return _URL_TEXT_RE.sub(lambda match: str(sanitize_telemetry_value("url", match.group(0))), text)
    except Exception:
        return _URL_TEXT_RE.sub(lambda match: _sanitize_url_for_log(match.group(0)), text)


def _sanitize_url_for_log(value: str) -> str:
    try:
        parsed = urllib.parse.urlsplit(value)
    except Exception:
        logger.debug("Failed to parse URL while redacting auth log text", exc_info=True)
        return value
    if not parsed.scheme or not parsed.netloc:
        return value

    netloc = parsed.netloc
    if "@" in netloc:
        host = parsed.hostname or parsed.netloc.rsplit("@", 1)[1]
        if parsed.port:
            host = f"{host}:{parsed.port}"
        netloc = f"[REDACTED]@{host}"

    query_parts = []
    for raw_part in parsed.query.split("&"):
        if not raw_part:
            continue
        if "=" not in raw_part:
            query_parts.append(_redact_log_query_part(raw_part))
            continue
        key, value = raw_part.split("=", 1)
        query_parts.append(f"{key}={_redact_log_query_part(value, key=key)}")
    return urllib.parse.urlunsplit((parsed.scheme, netloc, parsed.path, "&".join(query_parts), parsed.fragment))


def _redact_log_query_part(value: str, *, key: str = "") -> str:
    normalized = (key or value).replace("_", ".").replace("-", ".").lower()
    if any(part in normalized for part in ("authorization", "secret", "password", "passwd", "token", "api.key")):
        return "[REDACTED]"
    return value


def _exception_log_summary(exc: BaseException) -> str:
    """Return exception type and status metadata without rendering secret-bearing messages."""
    status = _exception_status_code(exc)
    if status:
        return f"{type(exc).__name__} status={status}"
    return type(exc).__name__


def _exception_status_code(exc: BaseException) -> str:
    for attr in ("code", "status", "status_code"):
        value = getattr(exc, attr, None)
        if value not in (None, ""):
            return str(value)
    response = getattr(exc, "response", None)
    if response is not None:
        for attr in ("status_code", "status"):
            value = getattr(response, attr, None)
            if value not in (None, ""):
                return str(value)
    return ""


def _dbutils_context():
    """Get the Databricks notebook context via IPython/dbutils, or None."""
    try:
        import IPython

        ip = IPython.get_ipython()
        if ip:
            dbutils = ip.user_ns.get("dbutils")
            if dbutils:
                return dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    except Exception:
        logger.debug("Failed to inspect Databricks dbutils notebook context", exc_info=True)
    return None


def _databricks_sdk_config(profile: str = ""):
    """Create a Databricks SDK Config, or None if SDK is unavailable."""
    try:
        from databricks.sdk.config import Config

        kwargs = {"profile": profile} if str(profile or "").strip() else {}
        return cast(Any, Config)(**kwargs)
    except Exception:
        logger.debug("Failed to create Databricks SDK config", exc_info=True)
        return None


def _env_file_value(key: str, path: str = "/etc/environment") -> str:
    """Read a simple KEY=value entry from an environment file."""
    try:
        with open(path, encoding="utf-8") as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                name, value = line.split("=", 1)
                if name.strip() != key:
                    continue
                return value.strip().strip("\"'")
    except OSError:
        return ""
    return ""


def _databricks_runtime_token_file() -> str:
    """Read the Databricks runtime token file when present."""
    try:
        with open("/var/lib/databricks/secrets/.databricks-token", encoding="utf-8") as handle:
            return _clean_runtime_string(handle.read())
    except OSError:
        return ""


def _runtime_conf_value(spark_session, conf_getter, key: str) -> str:
    if conf_getter is not None:
        try:
            return _clean_runtime_string(conf_getter(spark_session, key, ""))
        except TypeError:
            return _clean_runtime_string(conf_getter(spark_session, key))
        except Exception:
            logger.debug("Failed to read Spark conf key %s with supplied getter", key, exc_info=True)
            return ""
    if spark_session is None:
        return ""
    try:
        return _clean_runtime_string(spark_session.conf.get(key))
    except Exception:
        logger.debug("Failed to read Spark conf key %s", key, exc_info=True)
        return ""


def detect_runtime_workspace_host(
    spark_session=None,
    *,
    profile: str = "",
    conf_getter=None,
) -> str:
    """Detect the Databricks workspace host from runtime metadata."""
    for key in ("spark.databricks.workspaceUrl", "spark.databricks.workspace.url"):
        if value := _runtime_conf_value(spark_session, conf_getter, key):
            return value.rstrip("/")

    env_host = _clean_runtime_string(os.getenv("DATABRICKS_HOST", ""))
    if env_host:
        return env_host.rstrip("/")

    file_host = _clean_runtime_string(_env_file_value("DATABRICKS_HOST"))
    if file_host:
        return file_host.rstrip("/")

    ctx = _dbutils_context()
    if ctx:
        try:
            value = ctx.apiUrl().get()
            if value:
                clean = _clean_runtime_string(value)
                if clean:
                    return clean.rstrip("/")
        except Exception:
            logger.debug("Failed to inspect Databricks context API URL", exc_info=True)

    cfg = _databricks_sdk_config(profile)
    if cfg and getattr(cfg, "host", ""):
        return str(cfg.host).rstrip("/")

    return ""


def detect_runtime_bearer_token(
    spark_session=None,
    *,
    profile: str = "",
    conf_getter=None,
) -> str:
    """Detect a bearer token available in Databricks notebook/serverless runtimes."""
    if value := _runtime_conf_value(spark_session, conf_getter, "spark.databricks.token"):
        return value

    env_token = _clean_runtime_string(os.getenv("DATABRICKS_TOKEN", ""))
    if env_token:
        return env_token

    file_token = _databricks_runtime_token_file()
    if file_token:
        return file_token

    ctx = _dbutils_context()
    if ctx:
        try:
            value = ctx.apiToken().get()
            if value:
                clean = _clean_runtime_string(value)
                if clean:
                    return clean
        except Exception:
            logger.debug("Failed to inspect Databricks context API token", exc_info=True)

    cfg = _databricks_sdk_config(profile)
    if cfg:
        try:
            headers = cfg.authenticate()
            if headers and "Authorization" in headers:
                auth = str(headers["Authorization"])
                return auth[7:] if auth.startswith("Bearer ") else ""
        except Exception:
            logger.debug("Failed to authenticate with Databricks SDK config", exc_info=True)

    return ""


def acquire_oauth_token(
    endpoint: str,
    client_id: str,
    client_secret: str,
    *,
    spark_session=None,
    conf_getter=None,
    token_url: str = "",
    scopes: str = "",
    transport=None,
) -> str | None:
    """Acquire an OAuth token without exposing expiry metadata."""
    token, _ = acquire_oauth_token_with_expiry(
        endpoint,
        client_id,
        client_secret,
        spark_session=spark_session,
        conf_getter=conf_getter,
        token_url=token_url,
        scopes=scopes,
        transport=transport,
    )
    return token


def acquire_oauth_token_with_expiry(
    endpoint: str,
    client_id: str,
    client_secret: str,
    *,
    spark_session=None,
    conf_getter=None,
    token_url: str = "",
    scopes: str = "",
    transport=None,
) -> tuple[str | None, int]:
    """Acquire an OAuth2 token from the OTLP workspace endpoint."""
    if conf_getter is not None:
        token_url = token_url or conf_getter(spark_session, "spark.otel.auth.token.url", "")
        scopes = scopes or conf_getter(spark_session, "spark.otel.auth.scopes", "all-apis")
    resolved_scopes = str(scopes or "all-apis").strip() or "all-apis"
    resolved_token_url = str(token_url or "").strip()
    if not resolved_token_url:
        parsed = urllib.parse.urlparse(endpoint)
        if not parsed.scheme or not parsed.netloc:
            return None, 0
        resolved_token_url = f"https://{parsed.netloc}/oidc/v1/token"

    payload = urllib.parse.urlencode(
        {
            "grant_type": "client_credentials",
            "scope": resolved_scopes,
        }
    ).encode()
    credentials = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()

    max_attempts = 3
    for attempt in range(1, max_attempts + 1):
        try:
            req = urllib.request.Request(resolved_token_url, data=payload, method="POST")
            req.add_header("Authorization", f"Basic {credentials}")
            req.add_header("Content-Type", "application/x-www-form-urlencoded")
            with urllib.request.urlopen(
                req,
                timeout=10,
                **_oauth_urlopen_kwargs(resolved_token_url, transport),
            ) as resp:
                body = json.loads(resp.read())
                token = body.get("access_token")
                expires_in = int(body.get("expires_in", 3600) or 3600)
                if token:
                    return token, expires_in
                return None, 0
        except Exception as exc:
            logger.warning(
                "OAuth token acquisition attempt %d/%d failed for %s: %s",
                attempt,
                max_attempts,
                _redact_log_text(endpoint),
                _exception_log_summary(exc),
            )
            if attempt < max_attempts:
                import time

                time.sleep(2 ** (attempt - 1))
    return None, 0


def _oauth_urlopen_kwargs(token_url: str, transport) -> dict[str, Any]:
    resolved_transport = _oauth_transport_config(transport)
    if resolved_transport is None:
        return {}
    parsed = urllib.parse.urlparse(token_url)
    if parsed.scheme != "https":
        return {}

    import ssl

    context = ssl.create_default_context(cafile=resolved_transport.certificate_file or None)
    if resolved_transport.client_certificate_file:
        context.load_cert_chain(
            certfile=resolved_transport.client_certificate_file,
            keyfile=resolved_transport.client_key_file or None,
        )
    return {"context": context}


def _oauth_transport_config(transport):
    if transport is None:
        return None
    from pyspark_otel.config import ensure_transport_config

    resolved = ensure_transport_config(transport)
    if not (
        resolved.certificate_file
        or resolved.client_key_file
        or resolved.client_certificate_file
    ):
        return None
    return resolved


class AuthHeaderProvider:
    """Resolve auth headers on demand so long-lived exporters can refresh tokens."""

    def __init__(
        self,
        spark_session,
        endpoint: str,
        *,
        mode: str = "",
        client_id: str = "",
        client_secret: str = "",
        static_token: str = "",
        token_url: str = "",
        scopes: str = "",
        basic_username: str = "",
        basic_password: str = "",
        static_headers: Mapping[str, str] | None = None,
        databricks_profile: str = "",
        conf_getter=None,
        auto_precedence: tuple[str, ...] = AUTO_AUTH_PRECEDENCE,
        oauth_token_fetcher=None,
        native_headers_getter=None,
        final_bearer_token_getter=None,
        missing_auth_warning: str | None = None,
        transport=None,
    ):
        from pyspark_otel.config import clean_mapping, normalize_auth_mode

        self._spark_session = spark_session
        self._endpoint = endpoint
        self._mode = normalize_auth_mode(mode)
        self._client_id = client_id
        self._client_secret = client_secret
        self._static_token = static_token
        self._token_url = token_url
        self._scopes = scopes or "all-apis"
        self._basic_username = basic_username
        self._basic_password = basic_password
        self._databricks_profile = str(databricks_profile or "").strip()
        self._static_headers = clean_mapping(static_headers)
        self._conf_getter = conf_getter
        self._auto_precedence = tuple(auto_precedence)
        self._oauth_token_fetcher = oauth_token_fetcher or acquire_oauth_token_with_expiry
        self._native_headers_getter = native_headers_getter or sdk_auth_headers
        self._final_bearer_token_getter = final_bearer_token_getter
        self._missing_auth_warning = missing_auth_warning
        self._transport = _oauth_transport_config(transport)
        self._cached_oauth_token = None
        self._cached_oauth_expiry = 0.0
        self._oauth_refresh_event: threading.Event | None = None
        self._lock = threading.Lock()

    def headers(self) -> dict[str, str]:
        headers = dict(self._static_headers)
        mode = self._mode or "auto"

        if mode in {"none", "custom"}:
            self._maybe_add_final_bearer_token(headers)
            return headers
        if mode == "oauth":
            headers.update(self._oauth_headers())
            self._maybe_add_final_bearer_token(headers)
            return headers
        if mode == "bearer":
            headers.update(self._bearer_headers())
            self._maybe_add_final_bearer_token(headers)
            return headers
        if mode == "basic":
            headers.update(self._basic_headers())
            self._maybe_add_final_bearer_token(headers)
            return headers
        if mode == "native":
            headers.update(self._native_headers())
            self._maybe_add_final_bearer_token(headers)
            return headers

        for auth_mode in self._auto_precedence:
            candidate = self._headers_for_mode(auth_mode)
            if candidate:
                headers.update(candidate)
                break

        self._maybe_add_final_bearer_token(headers)
        if self._missing_auth_warning and not any(key.lower() == "authorization" for key in headers):
            logger.warning(self._missing_auth_warning)
        return headers

    def _headers_for_mode(self, mode: str) -> dict[str, str]:
        if mode == "oauth":
            return self._oauth_headers()
        if mode == "bearer":
            return self._bearer_headers()
        if mode == "basic":
            return self._basic_headers()
        if mode == "native":
            return self._native_headers()
        return {}

    def _maybe_add_final_bearer_token(self, headers: dict[str, str]) -> None:
        if any(key.lower() == "authorization" for key in headers):
            return
        if self._final_bearer_token_getter is None:
            return
        token = str(self._final_bearer_token_getter() or "").strip()
        if token:
            headers["Authorization"] = f"Bearer {token}"

    def _bearer_headers(self) -> dict[str, str]:
        if not self._static_token:
            return {}
        return {"Authorization": f"Bearer {self._static_token}"}

    def _basic_headers(self) -> dict[str, str]:
        if not self._basic_username or not self._basic_password:
            return {}
        token = base64.b64encode(
            f"{self._basic_username}:{self._basic_password}".encode()
        ).decode("ascii")
        return {"Authorization": f"Basic {token}"}

    def _oauth_headers(self) -> dict[str, str]:
        if not self._client_id or not self._client_secret:
            return {}
        import time

        while True:
            now = time.time()
            with self._lock:
                if self._cached_oauth_token and now < self._cached_oauth_expiry:
                    return {"Authorization": f"Bearer {self._cached_oauth_token}"}
                if self._oauth_refresh_event is None:
                    refresh_event = threading.Event()
                    self._oauth_refresh_event = refresh_event
                    break
                refresh_event = self._oauth_refresh_event
            refresh_event.wait()

        try:
            fetcher_kwargs = {
                "spark_session": self._spark_session,
                "conf_getter": self._conf_getter,
                "token_url": self._token_url,
                "scopes": self._scopes,
            }
            if self._transport is not None:
                fetcher_kwargs["transport"] = self._transport
            result = self._oauth_token_fetcher(
                self._endpoint,
                self._client_id,
                self._client_secret,
                **fetcher_kwargs,
            )
            if isinstance(result, tuple):
                token, expires_in = result
            else:
                token, expires_in = result, 3600
        except Exception:
            with self._lock:
                if self._oauth_refresh_event is refresh_event:
                    self._oauth_refresh_event = None
                    refresh_event.set()
            raise

        with self._lock:
            if self._oauth_refresh_event is refresh_event:
                self._oauth_refresh_event = None
                refresh_event.set()
            if self._cached_oauth_token and now < self._cached_oauth_expiry:
                return {"Authorization": f"Bearer {self._cached_oauth_token}"}
            if not token:
                if self._cached_oauth_token:
                    logger.warning(
                        "OAuth token refresh failed for %s; using expired cached token",
                        _redact_log_text(self._endpoint),
                    )
                    return {"Authorization": f"Bearer {self._cached_oauth_token}"}
                logger.warning(
                    "OAuth token acquisition failed for %s; no auth headers available",
                    _redact_log_text(self._endpoint),
                )
                return {}
            cache_ttl = _oauth_cache_ttl_seconds(expires_in)
            if cache_ttl > 0:
                self._cached_oauth_token = token
                self._cached_oauth_expiry = now + cache_ttl
            else:
                self._cached_oauth_token = None
                self._cached_oauth_expiry = 0.0
            return {"Authorization": f"Bearer {token}"}

    def _native_headers(self) -> dict[str, str]:
        try:
            return self._native_headers_getter(self._endpoint, profile=self._databricks_profile)
        except Exception as exc:
            logger.debug("Databricks native auth failed: %s", _exception_log_summary(exc))
            return {}


def _oauth_cache_ttl_seconds(expires_in: int | float | str | None) -> float:
    try:
        ttl = float(expires_in)
    except (TypeError, ValueError):
        ttl = 0.0
    if ttl <= 60:
        return 0.0
    return max(0.0, ttl - 60.0)


def sdk_auth_headers(endpoint: str, profile: str = "") -> dict[str, str]:
    """Get auth headers from the Databricks SDK."""
    DatabricksConfig: Any = None
    try:
        from databricks.sdk.config import Config as _DatabricksConfig

        DatabricksConfig = _DatabricksConfig
    except ImportError:
        pass

    attempts: list[dict[str, str]] = []
    clean_profile = str(profile or "").strip()
    host = ""
    if endpoint:
        parsed = urllib.parse.urlparse(endpoint)
        host = f"{parsed.scheme}://{parsed.netloc}" if parsed.scheme and parsed.netloc else ""
        if clean_profile and host:
            attempts.append({"profile": clean_profile, "host": host})
        elif host:
            attempts.append({"host": host})
    if clean_profile:
        attempts.append({"profile": clean_profile})
    else:
        attempts.append({})

    if DatabricksConfig is not None:
        ConfigAny = cast(Any, DatabricksConfig)
        for kwargs in attempts:
            try:
                cfg = ConfigAny(**kwargs)
                result = cfg.authenticate()
                if isinstance(result, dict) and result:
                    return result
                if callable(result):
                    headers = result(None)
                    if isinstance(headers, dict) and headers:
                        return headers
            except Exception:
                logger.debug("Databricks SDK auth attempt failed for %s", kwargs, exc_info=True)
                continue

    cli_headers = databricks_cli_auth_headers(profile=clean_profile, host=host)
    if cli_headers:
        return cli_headers

    return {}


def databricks_cli_auth_headers(profile: str = "", host: str = "") -> dict[str, str]:
    """Get auth headers from the Databricks CLI as a fallback."""
    args = ["databricks", "auth", "token", "--output", "json"]
    if profile:
        args.extend(["--profile", profile])
    elif host:
        args.extend(["--host", host])

    try:
        result = subprocess.run(
            args,
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (FileNotFoundError, OSError, subprocess.TimeoutExpired):
        return {}

    if result.returncode != 0:
        return {}

    try:
        payload = json.loads(result.stdout or "{}")
    except json.JSONDecodeError:
        return {}

    access_token = str(payload.get("access_token", "")).strip()
    if not access_token:
        return {}

    token_type = str(payload.get("token_type", "")).strip() or "Bearer"
    if token_type.lower() == "bearer":
        token_type = "Bearer"
    return {"Authorization": f"{token_type} {access_token}"}
