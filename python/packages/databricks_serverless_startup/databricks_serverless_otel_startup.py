"""Databricks Serverless startup bootstrap for pyspark-otel."""

from __future__ import annotations

import os
import sys
import traceback
from collections.abc import Mapping
from importlib import import_module

_DISABLE_ENV_KEY = "PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED"
_ENABLE_ENV_KEY = "PYSPARK_OTEL_SERVERLESS_STARTUP_ENABLED"
_DATABRICKS_RUNTIME_ENV_KEYS = (
    "DATABRICKS_RUNTIME_VERSION",
    "DATABRICKS_RUNTIME_ENVIRONMENT",
    "DATABRICKS_CLUSTER_ID",
    "DATABRICKS_WORKSPACE_ID",
    "DATABRICKS_SERVERLESS_ENV_ID",
    "DB_IS_DRIVER",
)
_CONFIG_MODULE_ENV_KEY = "PYSPARK_OTEL_SERVERLESS_STARTUP_CONFIG_MODULE"
_DEFAULT_CONFIG_MODULE = "databricks_serverless_otel_startup_config"
_CONFIG_ATTR_NAMES = ("INSTALL_KWARGS", "CONFIG")
_CONFIG_FACTORY_NAMES = ("install_kwargs", "get_install_kwargs")
_ENABLED_VALUES = {"1", "true", "yes", "on"}
_LAST_STARTUP_ERROR: str | None = None


def _startup_disabled() -> bool:
    return os.getenv(_DISABLE_ENV_KEY, "").strip().lower() in _ENABLED_VALUES


def _startup_explicitly_enabled() -> bool:
    return os.getenv(_ENABLE_ENV_KEY, "").strip().lower() in _ENABLED_VALUES


def _running_in_databricks_runtime() -> bool:
    return any(os.getenv(key, "").strip() for key in _DATABRICKS_RUNTIME_ENV_KEYS)


def _startup_allowed() -> bool:
    return (
        not _startup_disabled()
        and (_startup_explicitly_enabled() or _running_in_databricks_runtime())
    )


def _config_module_names() -> tuple[str, ...]:
    raw_value = os.getenv(_CONFIG_MODULE_ENV_KEY, "").strip()
    if raw_value:
        names = tuple(name.strip() for name in raw_value.split(",") if name.strip())
        if names:
            return names
    return (_DEFAULT_CONFIG_MODULE,)


def _config_from_module(module) -> Mapping[str, object]:
    for name in _CONFIG_FACTORY_NAMES:
        provider = getattr(module, name, None)
        if callable(provider):
            value = provider()
            break
    else:
        value = None
        for name in _CONFIG_ATTR_NAMES:
            if hasattr(module, name):
                value = getattr(module, name)
                break

    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise TypeError(
            f"{module.__name__} startup config must be a mapping, got {type(value).__name__}"
        )
    return value


def _load_install_kwargs() -> dict[str, object]:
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


def _install() -> None:
    """Install hooks without letting .pth import failures abort interpreter startup."""
    global _LAST_STARTUP_ERROR
    try:
        from pyspark_otel.startup import install

        install(**_load_install_kwargs())
        _LAST_STARTUP_ERROR = None
    except Exception:
        _LAST_STARTUP_ERROR = traceback.format_exc(limit=5)
        if os.getenv("PYSPARK_OTEL_SERVERLESS_STARTUP_DEBUG", "").strip().lower() in _ENABLED_VALUES:
            print(
                "databricks_serverless_otel_startup: startup hook installation failed",
                file=sys.stderr,
            )
            print(_LAST_STARTUP_ERROR, file=sys.stderr)


if _startup_allowed():
    _install()
