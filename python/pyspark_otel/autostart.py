"""Low-level startup hooks that instrument existing and future Spark sessions."""

from __future__ import annotations

import builtins
import functools
import logging
import threading
from typing import Any

import __main__
from pyspark_otel._export_auth import _exception_log_summary
from pyspark_otel._instrument_options import instrument_kwargs
from pyspark_otel._patching import patch_method, restore_originals

logger = logging.getLogger("pyspark.otel.autostart")

_BUILDER_METHOD_NAMES = ("getOrCreate", "create")


class _AutostartState:
    __slots__ = ("lock", "enabled", "instrument_kwargs", "originals")

    def __init__(self):
        self.lock = threading.Lock()
        self.enabled = False
        self.instrument_kwargs: dict[str, Any] = {}
        self.originals: list[tuple[type, str, object]] = []

    def reset(self) -> None:
        restore_originals(self.originals)
        self.enabled = False
        self.instrument_kwargs = {}


_state = _AutostartState()


def _enable(**options: Any) -> None:
    """Enable builder-level auto-instrumentation for future Spark sessions.

    This is used by :func:`pyspark_otel.startup.install`.
    """
    kwargs = instrument_kwargs(options, validate_unknown=True)
    with _state.lock:
        _state.instrument_kwargs = kwargs
        if not _state.enabled:
            _install_builder_hooks_locked()
            _state.enabled = True

    for session in _known_sessions():
        _instrument_session(session)


def _disable() -> None:
    """Remove builder hooks installed by :func:`_enable`."""
    with _state.lock:
        _state.reset()


def _install_builder_hooks_locked() -> None:
    for builder_cls, method_name in _builder_method_targets():
        _patch_builder_method_locked(builder_cls, method_name)


def _builder_method_targets() -> list[tuple[type, str]]:
    targets: list[tuple[type, str]] = []
    seen: set[tuple[type, str]] = set()

    for builder_cls in _candidate_builder_classes():
        for method_name in _BUILDER_METHOD_NAMES:
            method = getattr(builder_cls, method_name, None)
            target = (builder_cls, method_name)
            if callable(method) and target not in seen:
                seen.add(target)
                targets.append(target)

    return targets


def _candidate_builder_classes() -> list[type]:
    classes: list[type] = []

    try:
        from pyspark.sql import SparkSession

        builder_cls = getattr(SparkSession, "Builder", None)
        if builder_cls is not None:
            classes.append(builder_cls)
    except Exception:
        pass

    try:
        from databricks.connect import DatabricksSession

        builder_cls = getattr(DatabricksSession, "Builder", None)
        if builder_cls is not None:
            classes.append(builder_cls)
    except Exception:
        pass

    return classes


def _patch_builder_method_locked(builder_cls: type, method_name: str) -> None:
    def _factory(original):
        @functools.wraps(original)
        def wrapper(self, *args, **kwargs):
            session = original(self, *args, **kwargs)
            _instrument_session(session)
            return session

        return wrapper

    patch_method(
        builder_cls,
        method_name,
        _factory,
        marker="_pyspark_otel_autostart_patched",
        originals=_state.originals,
    )


def _known_sessions() -> list[object]:
    sessions: list[object] = []
    seen: set[int] = set()

    for candidate in (
        getattr(builtins, "spark", None),
        getattr(__main__, "spark", None),
        _active_spark_session(),
    ):
        if not _looks_like_session(candidate):
            continue
        sid = id(candidate)
        if sid in seen:
            continue
        seen.add(sid)
        sessions.append(candidate)

    return sessions


def _active_spark_session():
    try:
        from pyspark.sql import SparkSession

        getter = getattr(SparkSession, "getActiveSession", None)
        if callable(getter):
            return getter()
    except Exception:
        logger.debug("Could not inspect active PySpark session", exc_info=True)
    return None


def _looks_like_session(session) -> bool:
    if session is None or not callable(_declared_attr(session, "sql")):
        return False
    if _is_known_spark_session(session):
        return True
    if callable(_declared_attr(session, "addTag")):
        return True
    if _declared_attr(session, "sparkContext") is not None:
        return True
    client = _declared_attr(session, "client")
    return bool(
        client is not None
        and hasattr(client, "_channel")
        and (hasattr(client, "_internal_stub") or hasattr(client, "_stub"))
    )


def _declared_attr(obj, attr: str):
    if obj is None:
        return None
    instance_dict = getattr(obj, "__dict__", {})
    if isinstance(instance_dict, dict) and attr in instance_dict:
        return instance_dict[attr]
    for cls in type(obj).__mro__:
        if attr in getattr(cls, "__dict__", {}):
            return getattr(obj, attr, None)
    return None


def _is_known_spark_session(session) -> bool:
    for module_name, attr_name in (
        ("pyspark.sql", "SparkSession"),
        ("databricks.connect", "DatabricksSession"),
    ):
        try:
            module = __import__(module_name, fromlist=[attr_name])
            session_type = getattr(module, attr_name, None)
            if isinstance(session_type, type) and isinstance(session, session_type):
                return True
        except Exception:
            logger.debug("Could not check Spark session type %s.%s", module_name, attr_name, exc_info=True)
    return False


def _instrument_session(session) -> bool:
    if not _looks_like_session(session):
        return False

    kwargs = _instrument_kwargs_copy()
    try:
        from pyspark_otel.auto import _is_session_instrumented, instrument

        if _is_session_instrumented(session):
            return True

        instrument(session, **kwargs)
        return True
    except Exception as exc:
        logger.warning("Failed to auto-instrument Spark session: %s", _exception_log_summary(exc))
        if _should_raise_on_failure(kwargs):
            raise
        return False


def _instrument_kwargs_copy() -> dict[str, Any]:
    with _state.lock:
        return dict(_state.instrument_kwargs)


def _should_raise_on_failure(kwargs: dict[str, Any]) -> bool:
    from pyspark_otel._instrument_options import validation_requires_raise

    return validation_requires_raise(kwargs.get("validation", "off"))
