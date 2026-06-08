"""Sensitive telemetry policy shared by Python instrumentation paths."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote_plus, urlsplit, urlunsplit

REDACTED_VALUE = "[REDACTED]"

_TRUE_VALUES = {"1", "true", "t", "yes", "y", "on"}
_FALSE_VALUES = {"0", "false", "f", "no", "n", "off"}

_SQL_TEXT_CONF_KEYS = ("spark.otel.telemetry.capture.sql_text",)
_SQL_TEXT_ENV_KEYS = ("PYSPARK_OTEL_TELEMETRY_CAPTURE_SQL_TEXT",)
_PATH_CONF_KEYS = ("spark.otel.telemetry.capture.paths",)
_PATH_ENV_KEYS = ("PYSPARK_OTEL_TELEMETRY_CAPTURE_PATHS",)

_DYNAMIC_ATTRIBUTE_PREFIXES = (
    "spark.streaming.observed.",
)
_STABLE_DYNAMIC_ATTRIBUTE_KEYS = frozenset(
    {
        "spark.streaming.observed.name",
        "spark.streaming.observed.key",
        "spark.streaming.observed.index",
    }
)

_SENSITIVE_KEY_PARTS = (
    "secret",
    "password",
    "passwd",
    "authorization",
    "auth.token",
    "token",
    "credential",
    "private.key",
    "privatekey",
    "api.key",
    "apikey",
    "access.key",
    "accesskey",
    "account.key",
    "accountkey",
    "client.secret",
    "clientsecret",
    "bearer",
    "cookie",
    "csrf",
    "sas",
    "signature",
)

_SENSITIVE_URL_QUERY_PARTS = _SENSITIVE_KEY_PARTS + (
    "sig",
    "sessionid",
    "session.id",
    "session.token",
    "x.amz.signature",
    "x.amz.credential",
)
_OTEL_ATTRIBUTE_SCALAR_TYPES = (bool, str, int, float)
_MAX_STRUCTURED_ATTRIBUTE_LENGTH = 8192

_SQL_SECRET_VALUE_RE = re.compile(
    r"""
    (?:secret|password|passwd|token|authorization|credential|bearer|sas|
       api[\s_.-]*key|client[\s_.-]*secret|private[\s_.-]*key|
       account[\s_.-]*key|access[\s_.-]*key)
    [\w.\-]{0,80}
    \s*(?:=|:|=>)\s*
    (?:'[^']*'|"[^"]*"|[^\s,;)]+)
    """,
    re.IGNORECASE | re.VERBOSE,
)


@dataclass(frozen=True)
class TelemetryPolicy:
    """Runtime switches for sensitive or high-cardinality telemetry values."""

    capture_sql_text: bool = True
    capture_paths: bool = True


def telemetry_policy_from_config(spark_session=None) -> TelemetryPolicy:
    """Build the telemetry policy from Spark conf and environment variables.

    Spark conf takes precedence over environment variables so job/cluster
    config can override process defaults.
    """
    return TelemetryPolicy(
        capture_sql_text=_bool_setting(
            spark_session,
            _SQL_TEXT_CONF_KEYS,
            _SQL_TEXT_ENV_KEYS,
            default=True,
        ),
        capture_paths=_bool_setting(
            spark_session,
            _PATH_CONF_KEYS,
            _PATH_ENV_KEYS,
            default=True,
        ),
    )


def sanitize_telemetry_attributes(
    attributes: Mapping[str, Any] | None,
    *,
    policy: TelemetryPolicy | None = None,
    spark_session=None,
) -> dict[str, Any]:
    """Return a copy of attributes with sensitive values redacted or omitted."""
    if not attributes:
        return {}
    resolved_policy = policy or telemetry_policy_from_config(spark_session)
    sanitized: dict[str, Any] = {}
    for key, value in attributes.items():
        key_text = str(key)
        if not should_emit_telemetry_attribute(key_text, policy=resolved_policy):
            continue
        if value is None:
            continue
        sanitized[key_text] = sanitize_telemetry_value(
            key_text,
            value,
            policy=resolved_policy,
        )
    return sanitized


def sanitize_telemetry_value(
    key: str,
    value: Any,
    *,
    policy: TelemetryPolicy | None = None,
) -> Any:
    """Sanitize a single telemetry value for an already-approved attribute key."""
    key_text = str(key)
    if is_sensitive_telemetry_key(key_text):
        return REDACTED_VALUE
    if _is_sql_text_attribute(key_text) and isinstance(value, str):
        return _SQL_SECRET_VALUE_RE.sub(REDACTED_VALUE, value)
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    if isinstance(value, str):
        return _sanitize_url_like_string(value)
    if isinstance(value, Mapping) or _is_sequence(value):
        if not isinstance(value, Mapping):
            primitive_sequence = _otel_attribute_sequence(value)
            if primitive_sequence is not None:
                return tuple(
                    _sanitize_url_like_string(item) if isinstance(item, str) else item
                    for item in primitive_sequence
                )
        return _structured_value_to_attribute_string(value)
    if not isinstance(value, _OTEL_ATTRIBUTE_SCALAR_TYPES):
        return _truncate_structured_attribute(str(value))
    return value


def should_emit_telemetry_attribute(
    key: str,
    *,
    policy: TelemetryPolicy | None = None,
) -> bool:
    """Return whether a potentially high-cardinality attribute should be emitted."""
    resolved_policy = policy or TelemetryPolicy()
    if _is_streaming_source_offset_attribute(key):
        return False
    if _is_dynamic_attribute(key):
        return False
    if _is_sql_text_attribute(key):
        return resolved_policy.capture_sql_text
    if _is_path_attribute(key):
        return resolved_policy.capture_paths
    return True


def is_sensitive_telemetry_key(key: str) -> bool:
    """Return True when the key name conventionally carries a secret value."""
    normalized, compact = _normalized_key_forms(key)
    for part in _SENSITIVE_KEY_PARTS:
        part_normalized, part_compact = _normalized_key_forms(part)
        if part_normalized in normalized or part_compact in compact:
            return True
    return False


def _bool_setting(
    spark_session,
    conf_keys: tuple[str, ...],
    env_keys: tuple[str, ...],
    *,
    default: bool,
) -> bool:
    for key in conf_keys:
        raw = _spark_conf_get(spark_session, key)
        parsed = _parse_bool(raw)
        if parsed is not None:
            return parsed
    for key in env_keys:
        parsed = _parse_bool(os.getenv(key))
        if parsed is not None:
            return parsed
    return default


def _spark_conf_get(spark_session, key: str) -> str:
    if spark_session is None:
        return ""
    try:
        conf = getattr(spark_session, "conf", None)
        getter = getattr(conf, "get", None)
        if callable(getter):
            return str(getter(key, ""))
    except Exception:
        return ""
    return ""


def _parse_bool(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if not text:
        return None
    if text in _TRUE_VALUES:
        return True
    if text in _FALSE_VALUES:
        return False
    return None


def _is_sql_text_attribute(key: str) -> bool:
    return str(key).strip().lower() == "db.query.text"


def _is_path_attribute(key: str) -> bool:
    normalized, _compact = _normalized_key_forms(key)
    return normalized == "path" or normalized.endswith(".path") or normalized.endswith(".reader.path")


def _is_streaming_source_offset_attribute(key: str) -> bool:
    normalized, _compact = _normalized_key_forms(key)
    if not normalized.startswith("spark.streaming.source."):
        return False
    return normalized.endswith((
        ".start.offset",
        ".end.offset",
        ".latest.offset",
    ))


def _is_dynamic_attribute(key: str) -> bool:
    normalized, _compact = _normalized_key_forms(key)
    if normalized in _STABLE_DYNAMIC_ATTRIBUTE_KEYS:
        return False
    return any(normalized.startswith(prefix) for prefix in _DYNAMIC_ATTRIBUTE_PREFIXES)


def _normalized_key_forms(key: str) -> tuple[str, str]:
    normalized = str(key).strip()
    normalized = re.sub(r"([a-z0-9])([A-Z])", r"\1.\2", normalized).lower()
    normalized = normalized.replace("_", ".").replace("-", ".").replace(" ", ".")
    normalized = re.sub(r"\.+", ".", normalized)
    compact = normalized.replace(".", "")
    return normalized, compact


def _sanitize_url_like_string(value: str) -> str:
    if "://" not in value:
        return value
    try:
        parsed = urlsplit(value)
    except Exception:
        return value
    if not parsed.scheme or not parsed.netloc:
        return value

    netloc = parsed.netloc
    if "@" in netloc:
        host = netloc.rsplit("@", 1)[1]
        netloc = f"{REDACTED_VALUE}@{host}"

    query = _sanitize_query_string(parsed.query)
    return urlunsplit((parsed.scheme, netloc, parsed.path, query, parsed.fragment))


def _is_sequence(value: Any) -> bool:
    if isinstance(value, (str, bytes, bytearray)):
        return False
    return isinstance(value, Sequence)


def _otel_attribute_sequence(value: Any) -> tuple[Any, ...] | None:
    if not _is_sequence(value):
        return None
    try:
        items = list(value)
    except Exception:
        return None
    if all(item is None or isinstance(item, _OTEL_ATTRIBUTE_SCALAR_TYPES) for item in items):
        return tuple(items)
    return None


def _structured_value_to_attribute_string(value: Any) -> str:
    try:
        rendered = json.dumps(
            _sanitize_structured_value(value),
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
    except Exception:
        rendered = str(_sanitize_structured_value(value))
    return _truncate_structured_attribute(rendered)


def _sanitize_structured_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        sanitized = {}
        for key, item in value.items():
            key_text = str(key)
            sanitized[key_text] = (
                REDACTED_VALUE
                if is_sensitive_telemetry_key(key_text)
                else _sanitize_structured_value(item)
            )
        return sanitized
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, str):
        return _sanitize_url_like_string(value)
    if _is_sequence(value):
        return [_sanitize_structured_value(item) for item in value]
    if value is None or isinstance(value, _OTEL_ATTRIBUTE_SCALAR_TYPES):
        return value
    return str(value)


def _truncate_structured_attribute(value: str) -> str:
    if len(value) <= _MAX_STRUCTURED_ATTRIBUTE_LENGTH:
        return value
    preview = value[: _MAX_STRUCTURED_ATTRIBUTE_LENGTH - 64]
    while True:
        rendered = json.dumps(
            {"_truncated": True, "preview": preview},
            sort_keys=True,
            separators=(",", ":"),
        )
        if len(rendered) <= _MAX_STRUCTURED_ATTRIBUTE_LENGTH or not preview:
            return rendered
        preview = preview[: max(0, len(preview) - (len(rendered) - _MAX_STRUCTURED_ATTRIBUTE_LENGTH) - 1)]


def _sanitize_query_string(query: str) -> str:
    if not query:
        return ""
    parts: list[str] = []
    for raw_part in query.split("&"):
        if not raw_part:
            parts.append(raw_part)
            continue
        if "=" in raw_part:
            raw_key, raw_value = raw_part.split("=", 1)
            key = unquote_plus(raw_key)
            value = REDACTED_VALUE if _is_sensitive_url_query_key(key) else raw_value
            parts.append(f"{raw_key}={value}")
        else:
            key = unquote_plus(raw_part)
            parts.append(REDACTED_VALUE if _is_sensitive_url_query_key(key) else raw_part)
    return "&".join(parts)


def _is_sensitive_url_query_key(key: str) -> bool:
    normalized, compact = _normalized_key_forms(key)
    for part in _SENSITIVE_URL_QUERY_PARTS:
        part_normalized, part_compact = _normalized_key_forms(part)
        if part_normalized in normalized or part_compact in compact:
            return True
    return False
