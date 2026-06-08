"""Bounded Spark plan fingerprinting helpers."""

from __future__ import annotations

import hashlib
import hmac
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

_TRUE_VALUES = {"1", "true", "t", "yes", "y", "on"}
_FALSE_VALUES = {"0", "false", "f", "no", "n", "off"}

_CAPTURE_CONF_KEYS = ("spark.otel.telemetry.capture.plan_fingerprint",)
_CAPTURE_ENV_KEYS = ("PYSPARK_OTEL_TELEMETRY_CAPTURE_PLAN_FINGERPRINT",)
_LITERAL_CONF_KEYS = ("spark.otel.telemetry.capture.plan_literal_fingerprint",)
_LITERAL_ENV_KEYS = ("PYSPARK_OTEL_TELEMETRY_CAPTURE_PLAN_LITERAL_FINGERPRINT",)
_KEY_CONF_KEYS = ("spark.otel.telemetry.plan.fingerprint.key",)
_KEY_ENV_KEYS = ("PYSPARK_OTEL_TELEMETRY_PLAN_FINGERPRINT_KEY",)
_MAX_CHARS_CONF_KEYS = ("spark.otel.telemetry.plan.max_chars",)
_MAX_CHARS_ENV_KEYS = ("PYSPARK_OTEL_TELEMETRY_PLAN_MAX_CHARS",)

_DEFAULT_MAX_PLAN_CHARS = 65536
_CACHE_ATTR = "_pyspark_otel_plan_fingerprint_cache"

_UUID_RE = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")
_HEX_RE = re.compile(r"\b0x[0-9a-fA-F]+\b")
_EXPR_ID_RE = re.compile(r"#\d+[L]?\b")
_QUOTED_RE = re.compile(r"(?:'[^'\\]*(?:\\.[^'\\]*)*'|\"[^\"\\]*(?:\\.[^\"\\]*)*\")")
_NUMERIC_RE = re.compile(r"(?<![#\w])[-+]?(?:\d+\.\d+|\d+)(?:[eE][-+]?\d+)?[lLfFdD]?(?![\w])")
_WHITESPACE_RE = re.compile(r"[ \t]+")


@dataclass(frozen=True)
class PlanFingerprintPolicy:
    """Runtime policy for Spark analyzed-plan fingerprints."""

    capture: bool = False
    capture_literal_fingerprint: bool = False
    literal_fingerprint_key: str = ""
    max_plan_chars: int = _DEFAULT_MAX_PLAN_CHARS


def plan_fingerprint_policy_from_config(spark_session=None) -> PlanFingerprintPolicy:
    """Build plan-fingerprint policy from Spark conf and environment."""
    return PlanFingerprintPolicy(
        capture=_bool_setting(spark_session, _CAPTURE_CONF_KEYS, _CAPTURE_ENV_KEYS, default=False),
        capture_literal_fingerprint=_bool_setting(
            spark_session,
            _LITERAL_CONF_KEYS,
            _LITERAL_ENV_KEYS,
            default=False,
        ),
        literal_fingerprint_key=_string_setting(spark_session, _KEY_CONF_KEYS, _KEY_ENV_KEYS),
        max_plan_chars=_int_setting(
            spark_session,
            _MAX_CHARS_CONF_KEYS,
            _MAX_CHARS_ENV_KEYS,
            default=_DEFAULT_MAX_PLAN_CHARS,
            minimum=1024,
            maximum=1048576,
        ),
    )


def plan_fingerprint_attributes_from_dataframe(
    df: Any,
    *,
    spark_session=None,
    policy: PlanFingerprintPolicy | None = None,
) -> dict[str, Any]:
    """Return safe analyzed-plan fingerprint attributes for a DataFrame-like object."""
    if df is None:
        return {}
    resolved_policy = policy or plan_fingerprint_policy_from_config(spark_session)
    if not resolved_policy.capture:
        return {}

    cache_key = (
        bool(resolved_policy.capture_literal_fingerprint),
        bool(resolved_policy.literal_fingerprint_key),
        resolved_policy.max_plan_chars,
    )
    cached = _cache_get(df, cache_key)
    if cached is not None:
        return dict(cached)

    plan_text = _extract_analyzed_plan_text(df)
    if not plan_text:
        return {}

    attrs = _fingerprint_plan_text(
        plan_text,
        capture_literal_fingerprint=resolved_policy.capture_literal_fingerprint,
        literal_fingerprint_key=resolved_policy.literal_fingerprint_key,
        max_plan_chars=resolved_policy.max_plan_chars,
    )
    _cache_set(df, cache_key, attrs)
    return dict(attrs)


def _fingerprint_plan_text(
    plan_text: str,
    *,
    capture_literal_fingerprint: bool,
    literal_fingerprint_key: str,
    max_plan_chars: int,
) -> dict[str, Any]:
    text = str(plan_text or "")
    truncated = len(text) > max_plan_chars
    bounded_text = text[:max_plan_chars] if truncated else text
    normalized = _normalize_literal_insensitive_plan(bounded_text)
    literal_canonical = _canonical_plan_text(bounded_text, redact_literals=False)
    attrs: dict[str, Any] = {
        "spark.plan.fingerprint": _sha256_hex(normalized),
        "spark.plan.fingerprint.mode": "analyzed_literal_insensitive",
        "spark.plan.node_count": _node_count(normalized),
        "spark.plan.truncated": truncated,
    }
    if capture_literal_fingerprint and literal_fingerprint_key:
        attrs["spark.plan.literal_fingerprint"] = _hmac_sha256_hex(literal_fingerprint_key, literal_canonical)
        attrs["spark.plan.literal_fingerprint.mode"] = "analyzed_literal_sensitive_hmac"
    return attrs


def _extract_analyzed_plan_text(df: Any) -> str:
    try:
        jdf = getattr(df, "_jdf", None)
        if jdf is None:
            return ""
        query_execution = jdf.queryExecution()
        analyzed = query_execution.analyzed()
        tree_string = getattr(analyzed, "treeString", None)
        if callable(tree_string):
            return str(tree_string())
        return str(analyzed)
    except Exception:
        return ""


def _normalize_literal_insensitive_plan(plan_text: str) -> str:
    return _canonical_plan_text(plan_text, redact_literals=True)


def _canonical_plan_text(plan_text: str, *, redact_literals: bool) -> str:
    normalized = str(plan_text or "")
    if redact_literals:
        normalized = _UUID_RE.sub("?", normalized)
        normalized = _HEX_RE.sub("?", normalized)
        normalized = _EXPR_ID_RE.sub("#?", normalized)
        normalized = _QUOTED_RE.sub("?", normalized)
        normalized = _NUMERIC_RE.sub("?", normalized)
    lines = (
        _WHITESPACE_RE.sub(" ", line).strip()
        for line in normalized.splitlines()
    )
    return "\n".join(line for line in lines if line).strip()


def _sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()[:32]


def _hmac_sha256_hex(key: str, value: str) -> str:
    return hmac.new(
        str(key).encode("utf-8", errors="replace"),
        value.encode("utf-8", errors="replace"),
        hashlib.sha256,
    ).hexdigest()[:32]


def _node_count(plan_text: str) -> int:
    return sum(1 for line in str(plan_text or "").splitlines() if line.strip())


def _cache_get(df: Any, cache_key: tuple[bool, bool, int]) -> Mapping[str, Any] | None:
    try:
        cache = getattr(df, _CACHE_ATTR, None)
    except Exception:
        return None
    if isinstance(cache, Mapping):
        value = cache.get(cache_key)
        if isinstance(value, Mapping):
            return value
    return None


def _cache_set(df: Any, cache_key: tuple[bool, bool, int], attrs: Mapping[str, Any]) -> None:
    try:
        cache = getattr(df, _CACHE_ATTR, None)
        if not isinstance(cache, dict):
            cache = {}
            setattr(df, _CACHE_ATTR, cache)
        cache[cache_key] = dict(attrs)
    except Exception:
        pass


def _bool_setting(spark_session, conf_keys: tuple[str, ...], env_keys: tuple[str, ...], *, default: bool) -> bool:
    for key in conf_keys:
        parsed = _parse_bool(_spark_conf_get(spark_session, key))
        if parsed is not None:
            return parsed
    for key in env_keys:
        parsed = _parse_bool(os.getenv(key))
        if parsed is not None:
            return parsed
    return default


def _string_setting(spark_session, conf_keys: tuple[str, ...], env_keys: tuple[str, ...]) -> str:
    for key in conf_keys:
        value = _spark_conf_get(spark_session, key)
        if value:
            return value
    for key in env_keys:
        value = os.getenv(key, "")
        if value:
            return value
    return ""


def _int_setting(
    spark_session,
    conf_keys: tuple[str, ...],
    env_keys: tuple[str, ...],
    *,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    raw_values = [_spark_conf_get(spark_session, key) for key in conf_keys]
    raw_values.extend(os.getenv(key, "") for key in env_keys)
    for raw in raw_values:
        try:
            value = int(str(raw).strip())
        except Exception:
            continue
        return max(minimum, min(maximum, value))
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
