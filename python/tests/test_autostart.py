"""Tests for pyspark_otel.autostart."""

import builtins

import pytest

import pyspark_otel.autostart as autostart_mod
from tests.fakes import FakeTaggedSparkSession as FakeSparkSession


@pytest.fixture(autouse=True)
def reset_autostart():
    autostart_mod._state.reset()
    yield
    autostart_mod._state.reset()
    builtins.__dict__.pop("spark", None)


def _builder_class():
    class FakeBuilder:
        def __init__(self, session=None):
            self._session = session or FakeSparkSession()

        def getOrCreate(self):
            return self._session

        def create(self):
            return self._session

    return FakeBuilder


def _patch_builder_targets(monkeypatch, builder_cls, *methods):
    monkeypatch.setattr(
        autostart_mod,
        "_builder_method_targets",
        lambda: [(builder_cls, method) for method in methods],
    )


def test_enable_patches_get_or_create_and_create(monkeypatch):
    builder_cls = _builder_class()
    instrumented = []

    _patch_builder_targets(monkeypatch, builder_cls, "getOrCreate", "create")
    monkeypatch.setattr(
        autostart_mod,
        "_instrument_session",
        lambda session: instrumented.append(session) or True,
    )

    autostart_mod._enable(create_spans=False)

    builder = builder_cls()
    session_from_get = builder.getOrCreate()
    session_from_create = builder.create()

    assert instrumented == [session_from_get, session_from_create]


def test_enable_reinstruments_known_builtin_spark(monkeypatch):
    builder_cls = _builder_class()
    known = FakeSparkSession()
    builtins.spark = known
    instrumented = []

    _patch_builder_targets(monkeypatch, builder_cls, "getOrCreate")
    monkeypatch.setattr(
        autostart_mod,
        "_instrument_session",
        lambda session: instrumented.append(session) or True,
    )

    autostart_mod._enable(destination="main.otel")

    assert instrumented == [known]


def test_enable_updates_kwargs_on_second_call(monkeypatch):
    builder_cls = _builder_class()

    _patch_builder_targets(monkeypatch, builder_cls, "getOrCreate")
    monkeypatch.setattr(autostart_mod, "_known_sessions", lambda: [])

    autostart_mod._enable(create_spans=False)
    autostart_mod._enable(destination="main.otel", create_spans=True)

    assert autostart_mod._instrument_kwargs_copy()["create_spans"] is True
    assert autostart_mod._instrument_kwargs_copy()["destination"] == "main.otel"


def test_enable_passes_failure_logging_options_to_instrumentation(monkeypatch, tmp_path):
    builder_cls = _builder_class()

    _patch_builder_targets(monkeypatch, builder_cls, "getOrCreate")
    monkeypatch.setattr(autostart_mod, "_known_sessions", lambda: [])

    autostart_mod._enable(
        failure_log_dir=str(tmp_path),
        failure_min_level="ERROR",
    )

    kwargs = autostart_mod._instrument_kwargs_copy()
    assert kwargs["failure_log_dir"] == str(tmp_path)
    assert kwargs["failure_min_level"] == "ERROR"


def test_disable_restores_originals(monkeypatch):
    builder_cls = _builder_class()
    original = builder_cls.getOrCreate

    _patch_builder_targets(monkeypatch, builder_cls, "getOrCreate")
    monkeypatch.setattr(autostart_mod, "_known_sessions", lambda: [])

    autostart_mod._enable()
    assert builder_cls.getOrCreate is not original

    autostart_mod._disable()

    assert builder_cls.getOrCreate is original


def test_looks_like_session_filters_non_sessions():
    assert autostart_mod._looks_like_session(None) is False
    assert autostart_mod._looks_like_session(object()) is False
    assert autostart_mod._looks_like_session(FakeSparkSession()) is True


def test_looks_like_session_rejects_plain_sql_conf_mock():
    class _UserMock:
        conf = object()

        def sql(self, _query):
            return None

    assert autostart_mod._looks_like_session(_UserMock()) is False


def test_instrument_session_reraises_when_validation_raise(monkeypatch):
    def fail_instrument(*_args, **_kwargs):
        raise RuntimeError("bad startup config")

    monkeypatch.setattr("pyspark_otel.auto.instrument", fail_instrument)
    autostart_mod._state.instrument_kwargs = {"validation": "raise"}

    with pytest.raises(RuntimeError, match="bad startup config"):
        autostart_mod._instrument_session(FakeSparkSession())


def test_instrument_session_skips_cached_session_already_instrumented(monkeypatch):
    calls = []

    monkeypatch.setattr("pyspark_otel.auto._is_session_instrumented", lambda _session: True)
    monkeypatch.setattr("pyspark_otel.auto.instrument", lambda *args, **kwargs: calls.append((args, kwargs)))

    assert autostart_mod._instrument_session(FakeSparkSession()) is True
    assert calls == []


def test_instrument_session_warns_and_returns_false_without_validation_raise(monkeypatch):
    def fail_instrument(*_args, **_kwargs):
        raise RuntimeError("bad startup config")

    monkeypatch.setattr("pyspark_otel.auto.instrument", fail_instrument)
    autostart_mod._state.instrument_kwargs = {"validation": "warn"}

    assert autostart_mod._instrument_session(FakeSparkSession()) is False


def test_instrument_session_warning_does_not_render_secret_exception(monkeypatch, caplog):
    def fail_instrument(*_args, **_kwargs):
        raise RuntimeError("token_url=https://issuer.example.com/token?client_secret=secret")

    monkeypatch.setattr("pyspark_otel.auto.instrument", fail_instrument)
    autostart_mod._state.instrument_kwargs = {"validation": "warn"}
    caplog.set_level("WARNING", logger="pyspark.otel.autostart")

    assert autostart_mod._instrument_session(FakeSparkSession()) is False

    rendered = "\n".join(record.getMessage() for record in caplog.records)
    assert "RuntimeError" in rendered
    assert "client_secret" not in rendered
    assert "secret" not in rendered
