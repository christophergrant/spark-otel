"""Best-effort Databricks startup bootstrap for delayed SparkSession creation."""

from __future__ import annotations

import logging
import os
import sys
import threading
import time
from types import ModuleType

import pyspark_otel.autostart as autostart_mod
from pyspark_otel._instrument_options import instrument_kwargs

logger = logging.getLogger("pyspark.otel.startup")

_IMPORT_HOOK_TARGETS = (
    "databricks.connect",
    "pyspark.sql.session",
    "pyspark.sql.connect.session",
)
_DISABLE_ENV_KEY = "PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED"
_TRUE_VALUES = {"1", "true", "yes", "on"}
_DISABLED_VALUES = {"0", "false", "no", "off"}
_BACKGROUND_WATCH_ENV_KEY = "PYSPARK_OTEL_SERVERLESS_STARTUP_BACKGROUND_WATCH"
_BACKGROUND_WATCH_SECONDS = 30.0
_BACKGROUND_WATCH_INTERVAL_SECONDS = 0.2


class _StartupState:
    __slots__ = (
        "lock",
        "installed",
        "post_import_hooks_registered",
        "spark_context_hook_registered",
        "background_watch_started",
        "background_watch_stop",
        "background_watch_thread",
    )

    def __init__(self):
        self.lock = threading.Lock()
        self.background_watch_stop = threading.Event()
        self.background_watch_thread: threading.Thread | None = None
        self.installed = False
        self.post_import_hooks_registered = False
        self.spark_context_hook_registered = False
        self.background_watch_started = False

    def reset(self) -> None:
        self.installed = False
        self.post_import_hooks_registered = False
        self.spark_context_hook_registered = False
        self.background_watch_started = False
        self.background_watch_thread = None
        self.background_watch_stop = threading.Event()


_state = _StartupState()


def install(
    *,
    background_watch: bool | None = None,
    destination: str | None = None,
    endpoint: str | None = None,
    service_name: str | None = None,
    create_spans: bool | None = None,
    create_tables: bool = True,
    validation: str = "off",
    console: bool = False,
    export_interval_millis: int | None = None,
    failure_log_dir: str | None = None,
    failure_min_level: int | str | None = None,
    config=None,
    signals=None,
    privacy: str | None = None,
    capture_sql_text: bool | None = None,
    capture_paths: bool | None = None,
    capture_plan_fingerprint: bool | None = None,
    capture_plan_literal_fingerprint: bool | None = None,
    sample_rate: float | None = None,
    max_spans_per_session: int | None = None,
    max_attribute_bytes: int | None = None,
) -> None:
    """Install best-effort startup hooks for Databricks Python runtimes."""
    if startup_disabled():
        logger.info("Databricks Serverless startup hooks disabled by environment")
        return

    options = {
        "destination": destination,
        "endpoint": endpoint,
        "service_name": service_name,
        "create_spans": create_spans,
        "create_tables": create_tables,
        "validation": validation,
        "console": console,
        "export_interval_millis": export_interval_millis,
        "failure_log_dir": failure_log_dir,
        "failure_min_level": failure_min_level,
        "config": config,
        "signals": signals,
        "privacy": privacy,
        "capture_sql_text": capture_sql_text,
        "capture_paths": capture_paths,
        "capture_plan_fingerprint": capture_plan_fingerprint,
        "capture_plan_literal_fingerprint": capture_plan_literal_fingerprint,
        "sample_rate": sample_rate,
        "max_spans_per_session": max_spans_per_session,
        "max_attribute_bytes": max_attribute_bytes,
    }
    kwargs = instrument_kwargs(options)
    with _state.lock:
        _state.installed = True

    # Immediate best-effort for sessions and builders that already exist.
    autostart_mod._enable(**kwargs)
    _patch_loaded_modules()
    import_hooks_registered = bool(_register_post_import_hooks())
    spark_context_hook_registered = bool(_register_spark_context_hook())
    if _should_start_background_watch(
        background_watch=background_watch,
        import_hooks_registered=import_hooks_registered,
        spark_context_hook_registered=spark_context_hook_registered,
    ):
        _start_background_watch()


def startup_disabled() -> bool:
    """Return True when an environment-level kill switch disables startup hooks."""
    return os.getenv(_DISABLE_ENV_KEY, "").strip().lower() in _TRUE_VALUES


def reset_for_tests() -> None:
    """Test helper that clears local startup state and autostart patches."""
    uninstall()


def uninstall() -> None:
    """Remove startup hooks installed by :func:`install` where they are reversible."""
    with _state.lock:
        stop_event = _state.background_watch_stop
        thread = _state.background_watch_thread
        stop_event.set()
        _state.reset()
        autostart_mod._disable()
    if thread is not None and thread is not threading.current_thread() and hasattr(thread, "join"):
        thread.join(timeout=1.0)


def _patch_loaded_modules() -> None:
    for module_name in _IMPORT_HOOK_TARGETS:
        module = sys.modules.get(module_name)
        if isinstance(module, ModuleType):
            _patch_module(module)


def _patch_module(module: ModuleType) -> None:
    builder_classes = _builder_classes_from_module(module)
    if not builder_classes:
        return

    with autostart_mod._state.lock:
        for builder_cls in builder_classes:
            for method_name in autostart_mod._BUILDER_METHOD_NAMES:
                if callable(getattr(builder_cls, method_name, None)):
                    autostart_mod._patch_builder_method_locked(builder_cls, method_name)

    _instrument_known_sessions()


def _builder_classes_from_module(module: ModuleType) -> list[type]:
    classes: list[type] = []
    seen: set[type] = set()
    for attr_name in ("DatabricksSession", "SparkSession"):
        session_cls = getattr(module, attr_name, None)
        builder_cls = getattr(session_cls, "Builder", None) if session_cls is not None else None
        if isinstance(builder_cls, type) and builder_cls not in seen:
            seen.add(builder_cls)
            classes.append(builder_cls)
    return classes


def _register_post_import_hooks() -> bool:
    with _state.lock:
        if _state.post_import_hooks_registered:
            return True

    hook_registered = False

    try:
        from pyspark.databricks.utils.PostImportHook import register_post_import_hook

        for module_name in _IMPORT_HOOK_TARGETS:
            register_post_import_hook(_make_import_callback(module_name), module_name)
        hook_registered = True
    except Exception as exc:
        logger.debug("register_post_import_hook unavailable: %s", exc)

    if hook_registered:
        with _state.lock:
            _state.post_import_hooks_registered = True
        return True

    try:
        from pyspark.databricks.utils.PostImportHook import when_imported

        for module_name in _IMPORT_HOOK_TARGETS:
            when_imported(module_name)(_make_import_callback(module_name))
        with _state.lock:
            _state.post_import_hooks_registered = True
        return True
    except Exception as exc:
        logger.debug("when_imported unavailable: %s", exc)
        return False


def _make_import_callback(module_name: str):
    def _callback(module):
        try:
            _patch_module(module)
        except Exception as exc:
            logger.warning("Failed to patch imported module %s: %s", module_name, exc)

    return _callback


def _register_spark_context_hook() -> bool:
    with _state.lock:
        if _state.spark_context_hook_registered:
            return True

    spark_context_cls = None
    for module_name, attr_name in (
        ("pyspark.core.context", "SparkContext"),
        ("pyspark.context", "SparkContext"),
        ("pyspark", "SparkContext"),
    ):
        try:
            module = __import__(module_name, fromlist=[attr_name])
            spark_context_cls = getattr(module, attr_name, None)
            if spark_context_cls is not None:
                break
        except Exception:
            continue

    add_hook = getattr(spark_context_cls, "_add_after_init_hook", None) if spark_context_cls is not None else None
    if not callable(add_hook):
        return False

    try:
        add_hook(_after_spark_context_init)
    except Exception as exc:
        logger.debug("Could not register SparkContext after-init hook: %s", exc)
        return False

    with _state.lock:
        _state.spark_context_hook_registered = True
    return True


def _should_start_background_watch(
    *,
    background_watch: bool | None,
    import_hooks_registered: bool,
    spark_context_hook_registered: bool,
) -> bool:
    if background_watch is not None:
        return bool(background_watch)

    env_value = os.getenv(_BACKGROUND_WATCH_ENV_KEY, "").strip().lower()
    if env_value in _TRUE_VALUES:
        return True
    if env_value in _DISABLED_VALUES:
        return False

    return not (import_hooks_registered or spark_context_hook_registered)


def _after_spark_context_init(*_args, **_kwargs) -> None:
    try:
        _run_startup_pass()
    except Exception as exc:
        logger.warning("Failed in SparkContext after-init hook: %s", exc)


def _start_background_watch() -> None:
    with _state.lock:
        if _state.background_watch_started:
            return
        stop_event = threading.Event()
        _state.background_watch_stop = stop_event
        _state.background_watch_started = True

    thread = threading.Thread(
        target=_background_watch_loop,
        name="pyspark-otel-startup-watch",
        daemon=True,
    )
    with _state.lock:
        _state.background_watch_thread = thread
    thread.start()


def _background_watch_loop(stop_event: threading.Event | None = None) -> None:
    if stop_event is None:
        with _state.lock:
            stop_event = _state.background_watch_stop if _state.background_watch_started else threading.Event()
    deadline = time.monotonic() + _BACKGROUND_WATCH_SECONDS
    try:
        while time.monotonic() < deadline and not _event_is_set(stop_event):
            try:
                if _run_background_watch_iteration():
                    return
            except Exception:
                logger.debug("Background startup watch iteration failed", exc_info=True)
            stop_event.wait(_BACKGROUND_WATCH_INTERVAL_SECONDS)
    finally:
        with _state.lock:
            if _state.background_watch_thread is threading.current_thread():
                _state.background_watch_thread = None
                _state.background_watch_started = False


def _event_is_set(event) -> bool:
    is_set = getattr(event, "is_set", None)
    return bool(is_set()) if callable(is_set) else False


def _run_background_watch_iteration() -> bool:
    return _run_startup_pass()


def _instrument_known_sessions() -> bool:
    instrumented = False
    for session in autostart_mod._known_sessions():
        instrumented = autostart_mod._instrument_session(session) or instrumented
    return instrumented


def _run_startup_pass() -> bool:
    _patch_loaded_modules()
    return _instrument_known_sessions()
