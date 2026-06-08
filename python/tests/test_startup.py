"""Tests for pyspark_otel.startup."""

import inspect
import sys
import threading
import time
from types import ModuleType

import pytest

import pyspark_otel.autostart as autostart_mod
import pyspark_otel.startup as startup_mod


@pytest.fixture(autouse=True)
def reset_startup():
    startup_mod.reset_for_tests()
    yield
    startup_mod.reset_for_tests()


def _module_with_builder(module_name: str, session_name: str):
    module = ModuleType(module_name)

    class Builder:
        def __init__(self, session):
            self._session = session

        def getOrCreate(self):
            return self._session

        def create(self):
            return self._session

    session_cls = type(session_name, (), {"Builder": Builder})
    setattr(module, session_name, session_cls)
    return module, Builder


def test_install_calls_autostart_enable_hook(monkeypatch):
    calls = []
    monkeypatch.setattr(autostart_mod, "_enable", lambda **kwargs: calls.append(kwargs))
    monkeypatch.setattr(startup_mod, "_patch_loaded_modules", lambda: None)
    monkeypatch.setattr(startup_mod, "_register_post_import_hooks", lambda: None)
    monkeypatch.setattr(startup_mod, "_register_spark_context_hook", lambda: None)
    monkeypatch.setattr(startup_mod, "_start_background_watch", lambda: calls.append("watch"))

    startup_mod.install(destination="main.otel", create_spans=False, console=True)

    assert len(calls) == 2
    assert calls[0]["destination"] == "main.otel"
    assert calls[0]["create_spans"] is False
    assert calls[0]["console"] is True
    assert calls[1] == "watch"


def test_install_signature_exposes_supported_options():
    signature = inspect.signature(startup_mod.install)

    assert signature.parameters["background_watch"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["destination"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["validation"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["console"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["signals"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["failure_log_dir"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["failure_min_level"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["privacy"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["capture_sql_text"].kind is inspect.Parameter.KEYWORD_ONLY
    assert "attribute_filter" not in signature.parameters
    assert not any(param.kind is inspect.Parameter.VAR_KEYWORD for param in signature.parameters.values())


def test_install_skips_background_watch_when_import_hooks_available(monkeypatch):
    calls = []
    monkeypatch.setattr(autostart_mod, "_enable", lambda **kwargs: calls.append("enable"))
    monkeypatch.setattr(startup_mod, "_patch_loaded_modules", lambda: calls.append("patched"))
    monkeypatch.setattr(startup_mod, "_register_post_import_hooks", lambda: True)
    monkeypatch.setattr(startup_mod, "_register_spark_context_hook", lambda: False)
    monkeypatch.setattr(startup_mod, "_start_background_watch", lambda: calls.append("watch"))

    startup_mod.install(destination="main.otel")

    assert calls == ["enable", "patched"]


def test_install_background_watch_can_be_forced(monkeypatch):
    calls = []
    monkeypatch.setattr(autostart_mod, "_enable", lambda **kwargs: calls.append("enable"))
    monkeypatch.setattr(startup_mod, "_patch_loaded_modules", lambda: None)
    monkeypatch.setattr(startup_mod, "_register_post_import_hooks", lambda: True)
    monkeypatch.setattr(startup_mod, "_register_spark_context_hook", lambda: True)
    monkeypatch.setattr(startup_mod, "_start_background_watch", lambda: calls.append("watch"))

    startup_mod.install(destination="main.otel", background_watch=True)

    assert calls == ["enable", "watch"]


def test_uninstall_stops_background_watch_thread(monkeypatch):
    iterations = []
    started = threading.Event()

    def watch_iteration():
        iterations.append("tick")
        started.set()
        return False

    monkeypatch.setattr(startup_mod, "_BACKGROUND_WATCH_SECONDS", 30.0)
    monkeypatch.setattr(startup_mod, "_BACKGROUND_WATCH_INTERVAL_SECONDS", 10.0)
    monkeypatch.setattr(startup_mod, "_run_background_watch_iteration", watch_iteration)

    with startup_mod._state.lock:
        startup_mod._state.installed = True
    startup_mod._start_background_watch()
    assert started.wait(timeout=1.0)
    thread = startup_mod._state.background_watch_thread
    assert thread is not None

    startup_mod.uninstall()
    count = len(iterations)
    time.sleep(0.05)

    assert not thread.is_alive()
    assert len(iterations) == count


def test_install_respects_kill_switch(monkeypatch):
    calls = []
    monkeypatch.setenv("PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED", "1")
    monkeypatch.setattr(autostart_mod, "_enable", lambda **kwargs: calls.append(kwargs))
    monkeypatch.setattr(startup_mod, "_patch_loaded_modules", lambda: calls.append("patched"))
    monkeypatch.setattr(startup_mod, "_register_post_import_hooks", lambda: calls.append("imports"))
    monkeypatch.setattr(startup_mod, "_register_spark_context_hook", lambda: calls.append("spark-context"))
    monkeypatch.setattr(startup_mod, "_start_background_watch", lambda: calls.append("watch"))

    startup_mod.install(destination="main.otel", create_spans=False)

    assert calls == []
    assert startup_mod.startup_disabled() is True
    assert startup_mod._state.installed is False


def test_patch_loaded_modules_patches_known_module(monkeypatch):
    module, builder_cls = _module_with_builder("databricks.connect", "DatabricksSession")
    original = builder_cls.getOrCreate
    monkeypatch.setitem(sys.modules, "databricks.connect", module)
    monkeypatch.setattr(autostart_mod, "_known_sessions", lambda: [])

    startup_mod._patch_loaded_modules()

    assert builder_cls.getOrCreate is not original


def test_register_post_import_hooks_prefers_register_function(monkeypatch):
    registered = []
    hook_mod = ModuleType("pyspark.databricks.utils.PostImportHook")

    def register_post_import_hook(callback, name):
        registered.append((callback, name))

    hook_mod.register_post_import_hook = register_post_import_hook
    monkeypatch.setitem(sys.modules, "pyspark.databricks.utils.PostImportHook", hook_mod)

    assert startup_mod._register_post_import_hooks() is True

    assert [name for _callback, name in registered] == list(startup_mod._IMPORT_HOOK_TARGETS)


def test_register_post_import_hooks_deduplicates_repeated_calls(monkeypatch):
    registered = []
    hook_mod = ModuleType("pyspark.databricks.utils.PostImportHook")

    def register_post_import_hook(callback, name):
        registered.append((callback, name))

    hook_mod.register_post_import_hook = register_post_import_hook
    monkeypatch.setitem(sys.modules, "pyspark.databricks.utils.PostImportHook", hook_mod)

    assert startup_mod._register_post_import_hooks() is True
    assert startup_mod._register_post_import_hooks() is True

    assert [name for _callback, name in registered] == list(startup_mod._IMPORT_HOOK_TARGETS)


def test_install_registers_post_import_hooks_once(monkeypatch):
    registered = []
    hook_mod = ModuleType("pyspark.databricks.utils.PostImportHook")

    def register_post_import_hook(callback, name):
        registered.append((callback, name))

    hook_mod.register_post_import_hook = register_post_import_hook
    monkeypatch.setitem(sys.modules, "pyspark.databricks.utils.PostImportHook", hook_mod)
    monkeypatch.setattr(autostart_mod, "_enable", lambda **_kwargs: None)
    monkeypatch.setattr(startup_mod, "_patch_loaded_modules", lambda: None)
    monkeypatch.setattr(startup_mod, "_register_spark_context_hook", lambda: True)
    monkeypatch.setattr(startup_mod, "_start_background_watch", lambda: None)

    startup_mod.install(destination="main.otel")
    startup_mod.install(destination="main.otel")

    assert [name for _callback, name in registered] == list(startup_mod._IMPORT_HOOK_TARGETS)


def test_register_post_import_hooks_falls_back_to_when_imported(monkeypatch):
    registered = []
    hook_mod = ModuleType("pyspark.databricks.utils.PostImportHook")

    def when_imported(name):
        def _decorator(callback):
            registered.append((callback, name))
            return callback

        return _decorator

    hook_mod.when_imported = when_imported
    monkeypatch.setitem(sys.modules, "pyspark.databricks.utils.PostImportHook", hook_mod)

    assert startup_mod._register_post_import_hooks() is True

    assert [name for _callback, name in registered] == list(startup_mod._IMPORT_HOOK_TARGETS)


def test_after_spark_context_init_instruments_known_sessions(monkeypatch):
    seen = []
    monkeypatch.setattr(startup_mod, "_patch_loaded_modules", lambda: seen.append("patched"))
    monkeypatch.setattr(autostart_mod, "_known_sessions", lambda: ["spark"])
    monkeypatch.setattr(autostart_mod, "_instrument_session", lambda session: seen.append(session) or True)

    startup_mod._after_spark_context_init()

    assert seen == ["patched", "spark"]


def test_background_watch_iteration_instruments_known_sessions(monkeypatch):
    seen = []
    monkeypatch.setattr(startup_mod, "_patch_loaded_modules", lambda: seen.append("patched"))
    monkeypatch.setattr(autostart_mod, "_known_sessions", lambda: ["spark"])
    monkeypatch.setattr(autostart_mod, "_instrument_session", lambda session: seen.append(session) or True)

    assert startup_mod._run_background_watch_iteration() is True
    assert seen == ["patched", "spark"]


@pytest.mark.parametrize("value", ["1", "true", "yes", "on", " TRUE "])
def test_startup_disabled_accepts_enabled_values(monkeypatch, value):
    monkeypatch.setenv("PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED", value)

    assert startup_mod.startup_disabled() is True


@pytest.mark.parametrize("value", ["0", "false", "no", "off", "", "maybe"])
def test_startup_disabled_ignores_disabled_and_unknown_values(monkeypatch, value):
    monkeypatch.setenv("PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED", value)

    assert startup_mod.startup_disabled() is False


def test_builder_classes_from_module_deduplicates_builder_classes():
    module = ModuleType("fake.spark")

    class Builder:
        pass

    module.DatabricksSession = type("DatabricksSession", (), {"Builder": Builder})
    module.SparkSession = type("SparkSession", (), {"Builder": Builder})

    assert startup_mod._builder_classes_from_module(module) == [Builder]


def test_patch_module_ignores_modules_without_builders(monkeypatch):
    called = []
    monkeypatch.setattr(startup_mod, "_instrument_known_sessions", lambda: called.append("instrument"))

    startup_mod._patch_module(ModuleType("empty"))

    assert called == []


def test_make_import_callback_logs_patch_failures(monkeypatch):
    warnings = []
    callback = startup_mod._make_import_callback("pyspark.sql.session")

    monkeypatch.setattr(startup_mod, "_patch_module", lambda _module: (_ for _ in ()).throw(RuntimeError("boom")))
    monkeypatch.setattr(startup_mod.logger, "warning", lambda *args: warnings.append(args))

    callback(ModuleType("pyspark.sql.session"))

    assert warnings
    assert warnings[0][1] == "pyspark.sql.session"


def test_register_spark_context_hook_registers_once(monkeypatch):
    hooks = []
    context_mod = ModuleType("pyspark.core.context")

    class SparkContext:
        @staticmethod
        def _add_after_init_hook(callback):
            hooks.append(callback)

    context_mod.SparkContext = SparkContext
    monkeypatch.setitem(sys.modules, "pyspark.core.context", context_mod)

    assert startup_mod._register_spark_context_hook() is True
    assert startup_mod._register_spark_context_hook() is True

    assert hooks == [startup_mod._after_spark_context_init]


def test_register_spark_context_hook_returns_false_without_hook(monkeypatch):
    context_mod = ModuleType("pyspark.core.context")
    context_mod.SparkContext = type("SparkContext", (), {})
    monkeypatch.setitem(sys.modules, "pyspark.core.context", context_mod)

    assert startup_mod._register_spark_context_hook() is False


def test_register_spark_context_hook_handles_registration_failure(monkeypatch):
    context_mod = ModuleType("pyspark.core.context")

    class SparkContext:
        @staticmethod
        def _add_after_init_hook(_callback):
            raise RuntimeError("closed")

    context_mod.SparkContext = SparkContext
    monkeypatch.setitem(sys.modules, "pyspark.core.context", context_mod)

    assert startup_mod._register_spark_context_hook() is False


@pytest.mark.parametrize(
    ("background_watch", "env_value", "import_hooks", "context_hook", "expected"),
    [
        (True, "", True, True, True),
        (False, "", False, False, False),
        (None, "true", True, True, True),
        (None, "false", False, False, False),
        (None, "", False, False, True),
        (None, "", True, False, False),
        (None, "", False, True, False),
    ],
)
def test_should_start_background_watch(monkeypatch, background_watch, env_value, import_hooks, context_hook, expected):
    monkeypatch.setenv(startup_mod._BACKGROUND_WATCH_ENV_KEY, env_value)

    assert (
        startup_mod._should_start_background_watch(
            background_watch=background_watch,
            import_hooks_registered=import_hooks,
            spark_context_hook_registered=context_hook,
        )
        is expected
    )


def test_start_background_watch_is_idempotent(monkeypatch):
    started = []

    class FakeThread:
        def __init__(self, *, target, name, daemon):
            self.target = target
            self.name = name
            self.daemon = daemon

        def start(self):
            started.append((self.target, self.name, self.daemon))

    monkeypatch.setattr(startup_mod.threading, "Thread", FakeThread)

    startup_mod._start_background_watch()
    startup_mod._start_background_watch()

    assert started == [(startup_mod._background_watch_loop, "pyspark-otel-startup-watch", True)]


def test_background_watch_loop_stops_after_success(monkeypatch):
    calls = []
    waits = []

    class FakeEvent:
        def wait(self, timeout):
            waits.append(timeout)

    values = iter([0.0, 1.0])
    monkeypatch.setattr(startup_mod.time, "monotonic", lambda: next(values))
    monkeypatch.setattr(startup_mod.threading, "Event", lambda: FakeEvent())
    monkeypatch.setattr(startup_mod, "_BACKGROUND_WATCH_SECONDS", 10.0)
    monkeypatch.setattr(startup_mod, "_run_background_watch_iteration", lambda: calls.append("run") or True)

    startup_mod._background_watch_loop()

    assert calls == ["run"]
    assert waits == []


def test_background_watch_loop_waits_through_iteration_errors(monkeypatch):
    waits = []
    values = iter([0.0, 0.1, 0.3])

    class FakeEvent:
        def wait(self, timeout):
            waits.append(timeout)

    def fail_once():
        raise RuntimeError("transient")

    monkeypatch.setattr(startup_mod.time, "monotonic", lambda: next(values))
    monkeypatch.setattr(startup_mod.threading, "Event", lambda: FakeEvent())
    monkeypatch.setattr(startup_mod, "_BACKGROUND_WATCH_SECONDS", 0.2)
    monkeypatch.setattr(startup_mod, "_BACKGROUND_WATCH_INTERVAL_SECONDS", 0.05)
    monkeypatch.setattr(startup_mod, "_run_background_watch_iteration", fail_once)

    startup_mod._background_watch_loop()

    assert waits == [0.05]


def test_after_spark_context_init_swallows_startup_pass_failure(monkeypatch):
    warnings = []
    monkeypatch.setattr(startup_mod, "_run_startup_pass", lambda: (_ for _ in ()).throw(RuntimeError("boom")))
    monkeypatch.setattr(startup_mod.logger, "warning", lambda *args: warnings.append(args))

    startup_mod._after_spark_context_init()

    assert warnings


def test_instrument_known_sessions_returns_true_if_any_session_instrumented(monkeypatch):
    monkeypatch.setattr(autostart_mod, "_known_sessions", lambda: ["bad", "good"])
    monkeypatch.setattr(autostart_mod, "_instrument_session", lambda session: session == "good")

    assert startup_mod._instrument_known_sessions() is True
