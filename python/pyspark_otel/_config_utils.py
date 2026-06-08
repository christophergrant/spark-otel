"""Low-level configuration helpers shared by Python instrumentation modules."""

from __future__ import annotations

import configparser
import hashlib
import os
from collections.abc import Mapping, Sequence
from typing import Any, cast
from urllib.parse import unquote

_FINGERPRINT_SECRET_SALT = os.urandom(16)


def clean_str(value: str | None) -> str:
    if value is None:
        return ""
    return str(value).strip()


def coalesce_str(*values: str | None, default: str = "") -> str:
    """Return the first non-empty stripped string, or *default*."""
    for value in values:
        clean = clean_str(value)
        if clean:
            return clean
    return default


def parse_otlp_headers(raw: str | None) -> dict[str, str]:
    """Parse comma-separated ``k=v`` header pairs into a dict."""
    headers: dict[str, str] = {}
    if not raw:
        return headers
    for entry in str(raw).split(","):
        if "=" not in entry:
            continue
        key, value = entry.split("=", 1)
        key = unquote(key.strip())
        value = unquote(value.strip())
        if key and value:
            headers[key] = value
    return headers


def secret_fingerprint(value: str | None) -> str:
    clean = clean_str(value)
    if not clean:
        return ""
    return hashlib.sha256(_FINGERPRINT_SECRET_SALT + clean.encode("utf-8")).hexdigest()


def mapping_fingerprint(mapping: Mapping[str, str] | None) -> tuple[tuple[str, str], ...]:
    return tuple(
        (str(key), secret_fingerprint(str(value)))
        for key, value in sorted(dict(mapping or {}).items())
    )


def normalize_signal_names(signals: Sequence[str] | str | None) -> tuple[str, ...]:
    """Normalize signal names to ``("traces", "metrics", "logs")`` subsets."""
    if signals is None:
        return ()
    if isinstance(signals, str):
        raw_values = signals.split(",")
    else:
        raw_values = signals
    normalized: list[str] = []
    for raw in raw_values:
        value = clean_str(raw).lower()
        if not value:
            continue
        if value in {"all", "*"}:
            return ("traces", "metrics", "logs")
        if value in {"traces", "metrics", "logs"} and value not in normalized:
            normalized.append(value)
    return tuple(normalized)


def normalize_auth_mode(mode: str) -> str:
    """Validate auth mode names."""
    clean = str(mode or "").strip().lower()
    supported = {"", "auto", "oauth", "bearer", "basic", "native", "none", "custom"}
    return clean if clean in supported else "auto"


def normalize_otlp_compression(value: str | None) -> str:
    """Normalize OTLP compression values and validate supported choices."""
    clean = clean_str(value).lower().replace("_", "-")
    supported = {"", "none", "gzip", "deflate"}
    if clean not in supported:
        raise ValueError(f"Invalid OTLP compression {value!r}; must be '', 'none', 'gzip', or 'deflate'")
    return clean


def bool_from_str(value: str) -> bool:
    """Parse a string boolean (``1/true/yes/on/y``)."""
    return str(value).strip().lower() in {"1", "true", "yes", "on", "y"}


def conf_get(spark_session, key: str, default: str = "") -> str:
    """Read a Spark conf key, returning *default* on any failure."""
    if spark_session is None:
        return default
    try:
        value = spark_session.conf.get(key)
    except Exception:
        return default
    if value is None:
        return default
    if type(value).__module__ == "unittest.mock":
        return default
    return value


def first_conf_value(spark_session, keys) -> str:
    """Return the first non-empty Spark conf value from *keys*."""
    for key in keys:
        value = conf_get(spark_session, key)
        if value:
            return value
    return ""


def workspace_to_otlp_endpoint(workspace_host: str) -> str:
    """Construct the OTLP endpoint URL from a Databricks workspace host."""
    clean = clean_str(workspace_host)
    if not clean:
        return ""
    if clean.startswith("http://") or clean.startswith("https://"):
        host = clean
    else:
        host = f"https://{clean}"
    host = host.rstrip("/")
    if "://" in host:
        scheme_rest = host.split("://", 1)
        host_part = scheme_rest[1].split("/")[0]
        host = f"{scheme_rest[0]}://{host_part}"
    return f"{host}/api/2.0/otel"


def canonical_workspace_host(workspace_host: str) -> str:
    """Return a normalized Databricks workspace host without path suffixes."""
    normalized = normalize_hostname(workspace_host)
    if not normalized:
        return ""
    if "://" not in normalized:
        return normalized
    scheme, rest = normalized.split("://", 1)
    return f"{scheme}://{rest.split('/', 1)[0]}"


def resolve_databricks_profile(spark_session=None, explicit_profile: str | None = None) -> str:
    """Resolve the Databricks SDK profile from explicit config, Spark conf, or env."""
    return coalesce_str(
        explicit_profile,
        conf_get(spark_session, "spark.otel.databricks.profile"),
        os.getenv("PYSPARK_OTEL_DATABRICKS_PROFILE"),
        os.getenv("DATABRICKS_CONFIG_PROFILE"),
    )


def databricks_profile_settings(profile: str = "") -> dict[str, str]:
    """Read Databricks CLI profile settings from ``~/.databrickscfg``."""
    selected = coalesce_str(profile, os.getenv("DATABRICKS_CONFIG_PROFILE"))
    if not selected:
        return {}
    config_path = os.path.expanduser(os.getenv("DATABRICKS_CONFIG_FILE", "~/.databrickscfg"))
    parser = configparser.ConfigParser(interpolation=None)
    try:
        with open(config_path, encoding="utf-8") as handle:
            parser.read_file(handle)
    except OSError:
        return {}

    if selected.upper() == "DEFAULT":
        return {str(key): str(value).strip() for key, value in parser.defaults().items() if clean_str(value)}

    matched_section = next(
        (name for name in parser.sections() if name.lower() == selected.lower()),
        "",
    )
    if not matched_section:
        return {}

    return {str(key): str(value).strip() for key, value in parser.items(matched_section, raw=True) if clean_str(value)}


def databricks_sdk_host(profile: str = "") -> str:
    """Return the Databricks workspace host for the selected SDK profile, if any."""
    clean_profile = clean_str(profile)
    selected_profile = coalesce_str(clean_profile, os.getenv("DATABRICKS_CONFIG_PROFILE"))
    if not clean_profile:
        env_host = canonical_workspace_host(os.getenv("DATABRICKS_HOST") or "")
        if env_host:
            return env_host

    profile_host = canonical_workspace_host(databricks_profile_settings(selected_profile).get("host") or "")
    if profile_host:
        return profile_host
    if not selected_profile:
        return ""

    try:
        from databricks.sdk.config import Config
    except ImportError:
        return ""

    kwargs = {"profile": selected_profile}

    try:
        cfg = cast(Any, Config)(**kwargs)
    except Exception:
        return ""

    return canonical_workspace_host(getattr(cfg, "host", ""))


def normalize_hostname(hostname: str | None, default_scheme: str = "https") -> str:
    """Ensure *hostname* has a scheme and no trailing slash."""
    clean = clean_str(hostname)
    if not clean:
        return ""
    if "://" not in clean:
        clean = f"{default_scheme}://{clean}"
    return clean.rstrip("/")


def otlp_signal_endpoint(endpoint: str | None, signal: str) -> str:
    """Append ``/v1/{signal}`` to *endpoint* if not already present."""
    base = clean_str(endpoint).rstrip("/")
    if not base:
        return ""
    suffix = f"/v1/{signal}"
    if base.endswith(suffix):
        return base
    if base.endswith("/v1"):
        return f"{base}/{signal}"
    return f"{base}{suffix}"
