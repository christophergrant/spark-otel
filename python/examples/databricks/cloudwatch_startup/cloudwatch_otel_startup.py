"""Databricks Serverless startup bootstrap for CloudWatch OTel logging."""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
import traceback
from collections.abc import Mapping
from importlib import import_module
from typing import Any

_DISABLE_ENV_KEY = "CLOUDWATCH_OTEL_STARTUP_DISABLED"
_ENABLE_ENV_KEY = "CLOUDWATCH_OTEL_STARTUP_ENABLED"
_CONFIG_MODULE_ENV_KEY = "CLOUDWATCH_OTEL_STARTUP_CONFIG_MODULE"
_DEFAULT_CONFIG_MODULE = "cloudwatch_otel_startup_config"
_ENABLED_VALUES = {"1", "true", "yes", "on"}
_DATABRICKS_RUNTIME_ENV_KEYS = (
    "DATABRICKS_RUNTIME_VERSION",
    "DATABRICKS_RUNTIME_ENVIRONMENT",
    "DATABRICKS_CLUSTER_ID",
    "DATABRICKS_WORKSPACE_ID",
    "DATABRICKS_SERVERLESS_ENV_ID",
    "DB_IS_DRIVER",
)

_lock = threading.RLock()
_ready = threading.Event()
_started = False
_handle: Any | None = None
_startup_error: str | None = None


def _truthy_env(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in _ENABLED_VALUES


def _running_in_databricks_runtime() -> bool:
    return any(os.getenv(key, "").strip() for key in _DATABRICKS_RUNTIME_ENV_KEYS)


def _startup_allowed() -> bool:
    return (
        not _truthy_env(_DISABLE_ENV_KEY)
        and (_truthy_env(_ENABLE_ENV_KEY) or _running_in_databricks_runtime())
    )


def _config_module_names() -> tuple[str, ...]:
    raw_value = os.getenv(_CONFIG_MODULE_ENV_KEY, "").strip()
    if raw_value:
        names = tuple(name.strip() for name in raw_value.split(",") if name.strip())
        if names:
            return names
    return (_DEFAULT_CONFIG_MODULE,)


def _config_from_module(module) -> Mapping[str, object]:
    provider = getattr(module, "config", None)
    if callable(provider):
        value = provider()
    else:
        value = getattr(module, "CONFIG", None)
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise TypeError(
            f"{module.__name__} startup config must be a mapping, "
            f"got {type(value).__name__}"
        )
    return value


def _load_config() -> dict[str, object]:
    for module_name in _config_module_names():
        try:
            module = import_module(module_name)
        except ModuleNotFoundError as exc:
            if exc.name == module_name:
                continue
            raise
        return {
            str(key): value
            for key, value in _config_from_module(module).items()
            if value is not None
        }
    return {}


def _clean_required(config: Mapping[str, object], key: str) -> str:
    value = str(config.get(key) or "").strip()
    if not value:
        raise ValueError(f"CloudWatch startup config requires {key!r}")
    return value


def _configured_level(value: object) -> int:
    if isinstance(value, int):
        return value
    text = str(value or "INFO").strip().upper()
    if text.isdigit():
        return int(text)
    level = getattr(logging, text, None)
    if not isinstance(level, int):
        raise ValueError(f"Unsupported CloudWatch startup log level: {value!r}")
    return level


def _looks_like_runtime_not_ready(exc: BaseException) -> bool:
    text = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    if "servicecredentials.py" not in text:
        return False
    retryable_markers = (
        "apiToken",
        "DatabricksReplContext",
        "'NoneType' object is not subscriptable",
    )
    return any(marker in text for marker in retryable_markers)


def _resolve_databricks_runtime_objects() -> tuple[Any | None, Any | None]:
    ipython = sys.modules.get("IPython")
    get_ipython = getattr(ipython, "get_ipython", None)
    if not callable(get_ipython):
        return None, None
    try:
        ip = get_ipython()
    except Exception:
        return None, None
    if ip is None:
        return None, None
    user_ns = getattr(ip, "user_ns", {}) or {}
    return user_ns.get("dbutils"), user_ns.get("spark")


def _configure(config: Mapping[str, object]) -> None:
    timeout_seconds = float(config.get("startup_timeout_seconds") or 60.0)
    poll_seconds = float(config.get("startup_poll_seconds") or 0.5)
    deadline = time.monotonic() + timeout_seconds
    dbutils = None
    spark = None

    while time.monotonic() < deadline:
        dbutils, spark = _resolve_databricks_runtime_objects()
        if dbutils is not None:
            break
        time.sleep(poll_seconds)

    if dbutils is None:
        raise RuntimeError("Timed out waiting for Databricks dbutils")

    from pyspark_otel.cloudwatch import (
        boto3_session_from_service_credential,
        configure_cloudwatch_log_export,
        ensure_cloudwatch_log_destination,
    )

    service_credential = _clean_required(config, "service_credential")
    region = _clean_required(config, "region")
    log_group = _clean_required(config, "log_group")
    log_stream = _clean_required(config, "log_stream")

    logger_name = str(config.get("logger_name") or "").strip() or None
    last_error: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            boto3_session = boto3_session_from_service_credential(
                service_credential,
                region=region,
                dbutils=dbutils,
            )
            ensure_cloudwatch_log_destination(
                boto3_session.client("logs", region_name=region),
                log_group=log_group,
                log_stream=log_stream,
            )
            handle = configure_cloudwatch_log_export(
                spark,
                service_credential=service_credential,
                region=region,
                log_group=log_group,
                log_stream=log_stream,
                service_name=str(config.get("service_name") or "databricks-serverless"),
                logger_name=logger_name,
                level=_configured_level(config.get("level")),
                validation=str(config.get("validation") or "raise"),
                timeout=float(config.get("export_timeout_seconds") or 10.0),
                dbutils=dbutils,
                boto3_session=boto3_session,
            )
            break
        except Exception as exc:
            if not _looks_like_runtime_not_ready(exc):
                raise
            last_error = exc
            time.sleep(poll_seconds)
    else:
        raise RuntimeError("Timed out waiting for Databricks service credential runtime") from last_error

    global _handle
    with _lock:
        _handle = handle


def _worker() -> None:
    global _startup_error
    try:
        _configure(_load_config())
        _startup_error = None
    except Exception:
        _startup_error = traceback.format_exc(limit=8)
        if _truthy_env("CLOUDWATCH_OTEL_STARTUP_DEBUG"):
            print("cloudwatch_otel_startup: startup hook failed", file=sys.stderr)
            print(_startup_error, file=sys.stderr)
    finally:
        _ready.set()


def install() -> None:
    """Start CloudWatch logging setup in the background."""
    global _started
    if not _startup_allowed():
        return
    with _lock:
        if _started:
            return
        _started = True
    thread = threading.Thread(
        target=_worker,
        name="cloudwatch-otel-startup",
        daemon=True,
    )
    thread.start()


def assert_configured(timeout_seconds: float = 120.0) -> None:
    """Raise if startup did not complete successfully within the timeout."""
    if not _started:
        raise RuntimeError("CloudWatch OTel startup was not started")
    if not _ready.wait(float(timeout_seconds)):
        raise RuntimeError("Timed out waiting for CloudWatch OTel startup")
    if _startup_error:
        raise RuntimeError(_startup_error)


def force_flush(timeout_millis: int = 10000) -> None:
    """Flush the configured CloudWatch OTel provider, if startup succeeded."""
    with _lock:
        handle = _handle
    if handle is not None:
        handle.force_flush(timeout_millis=int(timeout_millis))


def status() -> dict[str, object]:
    """Return startup state for notebook smoke tests."""
    return {
        "started": _started,
        "ready": _ready.is_set(),
        "configured": _handle is not None,
        "error": _startup_error,
    }


install()
