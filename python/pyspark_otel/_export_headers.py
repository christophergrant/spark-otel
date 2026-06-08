"""Header, service-name, and auth resolution for export entrypoints."""

from __future__ import annotations

import urllib.parse
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark_otel.config import OtelConfig


def resolve_headers_and_service(
    spark_session,
    config: OtelConfig | None,
    endpoint: str,
    default_service: str,
    *,
    signal: str = "",
    table_header_key: str = "X-Databricks-UC-Table-Name",
) -> tuple[dict[str, str], str]:
    """Resolve OTLP headers and service name."""
    headers: dict[str, str] = {}
    service_name = default_service

    if config is not None:
        headers.update(config.headers)
        if config.service_name:
            service_name = config.service_name

        table_name = _table_for_signal(config, signal)
        if table_name:
            headers[table_header_key] = table_name
        return headers, service_name

    if spark_session is not None:
        from pyspark_otel.config import parse_otlp_headers

        try:
            raw_headers = spark_session.conf.get("spark.otel.exporter.otlp.headers")
            if raw_headers:
                headers.update(parse_otlp_headers(raw_headers))
        except Exception:
            pass
        try:
            sn = spark_session.conf.get("spark.otel.service.name")
            if sn:
                service_name = sn
        except Exception:
            pass
        if signal:
            conf_key = f"spark.otel.databricks.{signal}.table"
            try:
                table = spark_session.conf.get(conf_key)
                if table:
                    headers[table_header_key] = table
            except Exception:
                pass

    return headers, service_name


def resolve_auth_headers(
    spark_session,
    config: OtelConfig | None,
    endpoint: str,
    *,
    auth_header_provider_cls: type,
    oauth_token_fetcher: Callable[..., tuple[str | None, int]],
    runtime_token_detector: Callable[..., str],
    runtime_host_detector: Callable[..., str],
    sdk_auth_headers: Callable[..., dict[str, str]],
) -> dict[str, str]:
    """Resolve auth config into concrete HTTP headers."""
    from pyspark_otel._export_auth import AUTO_AUTH_PRECEDENCE
    from pyspark_otel.config import conf_get, normalize_auth_mode, resolve_databricks_profile

    profile = config.profile if config is not None else resolve_databricks_profile(spark_session)
    native_auth_allowed = _allows_native_databricks_auth(
        spark_session,
        endpoint,
        profile=profile,
        runtime_host_detector=runtime_host_detector,
    )
    resolved_headers: dict[str, str] = {}

    if config is not None and config.auth:
        auth = config.auth
        mode = normalize_auth_mode(auth.mode)
        runtime_token_getter = None
        native_headers_getter = None
        auto_precedence = AUTO_AUTH_PRECEDENCE
        if mode in {"", "auto", "native"} and native_auth_allowed:

            def _get_runtime_token():
                return runtime_token_detector(
                    spark_session,
                    profile=config.profile,
                    conf_getter=conf_get,
                )

            runtime_token_getter = _get_runtime_token
            native_headers_getter = sdk_auth_headers
        elif mode in {"", "auto", "native"}:

            def _empty_native_headers(endpoint, profile=""):
                return {}

            native_headers_getter = _empty_native_headers
            auto_precedence = tuple(mode for mode in AUTO_AUTH_PRECEDENCE if mode != "native")
        provider = auth_header_provider_cls(
            spark_session,
            endpoint,
            mode=auth.mode,
            client_id=auth.client_id,
            client_secret=auth.client_secret,
            static_token=auth.token,
            token_url=auth.token_url,
            scopes=auth.scopes,
            basic_username=auth.basic_username,
            basic_password=auth.basic_password,
            static_headers=auth.headers,
            databricks_profile=config.profile,
            conf_getter=conf_get,
            auto_precedence=auto_precedence,
            oauth_token_fetcher=oauth_token_fetcher,
            native_headers_getter=native_headers_getter,
            final_bearer_token_getter=runtime_token_getter,
            transport=config.transport,
        )
        headers = provider.headers()
        resolved_headers = dict(headers)
        if mode in {"none", "custom", "oauth", "bearer", "basic"}:
            return headers
        if headers and any(key.lower() == "authorization" for key in headers):
            return headers

    if not native_auth_allowed:
        return resolved_headers

    if profile:
        return _merge_headers(resolved_headers, sdk_auth_headers(endpoint, profile=profile))

    if spark_session is not None:
        try:
            cfg = spark_session.client._builder._config
            result = cfg.authenticate()
            if isinstance(result, dict) and result:
                return _merge_headers(resolved_headers, result)
        except Exception:
            pass

    runtime_token = runtime_token_detector(
        spark_session,
        profile=profile,
        conf_getter=conf_get,
    )
    if runtime_token:
        return _merge_headers(resolved_headers, {"Authorization": f"Bearer {runtime_token}"})

    return _merge_headers(resolved_headers, sdk_auth_headers(endpoint))


def _table_for_signal(config: Any, signal: str) -> str:
    if not signal or config is None:
        return ""
    return getattr(config.tables, signal, "") or ""


def _allows_native_databricks_auth(
    spark_session,
    endpoint: str,
    *,
    profile: str = "",
    runtime_host_detector: Callable[..., str],
) -> bool:
    endpoint_host = _https_netloc_key(endpoint)
    if endpoint_host is None:
        return False

    from pyspark_otel.config import conf_get, databricks_sdk_host

    candidates = [
        runtime_host_detector(
            spark_session,
            profile=profile,
            conf_getter=conf_get,
        ),
        databricks_sdk_host(profile),
    ]

    for candidate in candidates:
        if _netloc_key(candidate) == endpoint_host:
            return True
    return False


def _https_netloc_key(value: str | None) -> tuple[str, int] | None:
    parsed = _parse_url(value)
    if parsed.scheme.lower() != "https":
        return None
    return _parsed_netloc_key(parsed)


def _netloc_key(value: str | None) -> tuple[str, int] | None:
    return _parsed_netloc_key(_parse_url(value))


def _parsed_netloc_key(parsed: urllib.parse.ParseResult) -> tuple[str, int] | None:
    if not parsed.hostname:
        return None
    scheme = parsed.scheme.lower()
    default_port = 443 if scheme == "https" else 80 if scheme == "http" else None
    try:
        port = parsed.port
    except ValueError:
        return None
    return parsed.hostname.lower(), port or default_port or -1


def _parse_url(value: str | None) -> urllib.parse.ParseResult:
    from pyspark_otel._config_utils import normalize_hostname

    normalized = normalize_hostname(value)
    return urllib.parse.urlparse(normalized)


def _merge_headers(base: dict[str, str], extra: dict[str, str]) -> dict[str, str]:
    if not base:
        return dict(extra)
    merged = dict(base)
    merged.update(extra)
    return merged
