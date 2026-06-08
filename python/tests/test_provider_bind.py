from __future__ import annotations

import gc
from contextlib import contextmanager

from opentelemetry import trace

import pyspark_otel._provider_bind as provider_bind


class _FakeTracer:
    def __init__(self, calls):
        self.calls = calls

    def start_span(self, *args, **kwargs):
        self.calls.append(("start_span", args, kwargs))
        return "span"

    @contextmanager
    def start_as_current_span(self, *args, **kwargs):
        self.calls.append(("start_as_current_span", args, kwargs))
        yield "current-span"


class _FakeTracerProvider:
    def __init__(self):
        self.calls = []

    def get_tracer(self, *args, **kwargs):
        self.calls.append(("get_tracer", args, kwargs))
        return _FakeTracer(self.calls)


class _FakeInstrument:
    def __init__(self, meter, name):
        self._meter = meter
        self._name = name

    def add(self, value):
        self._meter.calls.append((self._name, "add", value))

    def record(self, value):
        self._meter.calls.append((self._name, "record", value))


class _FakeMeter:
    def __init__(self, calls):
        self.calls = calls

    def _instrument(self, factory_name, *args, **kwargs):
        self.calls.append((factory_name, args, kwargs))
        return _FakeInstrument(self, factory_name)

    def create_counter(self, *args, **kwargs):
        return self._instrument("create_counter", *args, **kwargs)

    def create_up_down_counter(self, *args, **kwargs):
        return self._instrument("create_up_down_counter", *args, **kwargs)

    def create_histogram(self, *args, **kwargs):
        return self._instrument("create_histogram", *args, **kwargs)

    def create_gauge(self, *args, **kwargs):
        return self._instrument("create_gauge", *args, **kwargs)

    def create_observable_counter(self, *args, **kwargs):
        return self._instrument("create_observable_counter", *args, **kwargs)

    def create_observable_up_down_counter(self, *args, **kwargs):
        return self._instrument("create_observable_up_down_counter", *args, **kwargs)

    def create_observable_gauge(self, *args, **kwargs):
        return self._instrument("create_observable_gauge", *args, **kwargs)


class _FakeMeterProvider:
    def __init__(self, label):
        self.label = label
        self.calls = []

    def get_meter(self, *args, **kwargs):
        self.calls.append(("get_meter", args, kwargs))
        return _FakeMeter(self.calls)


class _FakeLogger:
    def __init__(self, calls):
        self.calls = calls
        self.logger_id = "fake-logger"

    def emit(self, *args, **kwargs):
        self.calls.append(("emit", args, kwargs))


class _FakeLoggerProvider:
    def __init__(self):
        self.calls = []

    def get_logger(self, *args, **kwargs):
        self.calls.append(("get_logger", args, kwargs))
        return _FakeLogger(self.calls)


def test_swappable_tracer_delegates_to_current_provider():
    first = _FakeTracerProvider()
    second = _FakeTracerProvider()
    provider = provider_bind._SwappableTracerProvider()
    tracer = provider.get_tracer("scope", "1.0", "schema", {"tenant": "acme"})

    provider.set_delegate(first)
    assert tracer.start_span("first") == "span"
    with tracer.start_as_current_span("active") as span:
        assert span == "current-span"

    provider.set_delegate(second)
    assert tracer.start_span("second") == "span"

    assert first.calls == [
        (
            "get_tracer",
            ("scope",),
            {"instrumenting_library_version": "1.0", "schema_url": "schema", "attributes": {"tenant": "acme"}},
        ),
        ("start_span", ("first",), {}),
        ("start_as_current_span", ("active",), {}),
    ]
    assert second.calls == [
        (
            "get_tracer",
            ("scope",),
            {"instrumenting_library_version": "1.0", "schema_url": "schema", "attributes": {"tenant": "acme"}},
        ),
        ("start_span", ("second",), {}),
    ]


def test_swappable_meter_rebuilds_cached_instruments_when_delegate_changes():
    first = _FakeMeterProvider("first")
    second = _FakeMeterProvider("second")
    provider = provider_bind._SwappableMeterProvider()
    meter = provider.get_meter("scope", "1.0", "schema", {"tenant": "acme"})

    provider.set_delegate(first)
    counter = meter.create_counter("count", "1", "total")
    counter.add(1)
    meter.create_up_down_counter("up").add(2)
    meter.create_histogram("hist", explicit_bucket_boundaries_advisory=[1, 2]).record(3)
    meter.create_gauge("gauge").record(4)
    observable = meter.create_observable_gauge("obs", callbacks=[lambda _options: []])

    provider.set_delegate(second)
    counter.add(5)
    observable.record(6)

    assert meter.name == "scope"
    assert meter.version == "1.0"
    assert meter.schema_url == "schema"
    assert first.calls[0] == (
        "get_meter",
        ("scope",),
        {"version": "1.0", "schema_url": "schema", "attributes": {"tenant": "acme"}},
    )
    assert ("create_counter", ("count", "1", "total"), {}) in first.calls
    assert (
        "create_observable_gauge",
        ("obs",),
        {"callbacks": [observable._kwargs["callbacks"][0]], "unit": "", "description": ""},
    ) in first.calls
    assert second.calls[0] == (
        "get_meter",
        ("scope",),
        {"version": "1.0", "schema_url": "schema", "attributes": {"tenant": "acme"}},
    )
    assert ("create_counter", ("count", "1", "total"), {}) in second.calls
    assert (
        "create_observable_gauge",
        ("obs",),
        {"callbacks": [observable._kwargs["callbacks"][0]], "unit": "", "description": ""},
    ) in second.calls


def test_swappable_meter_provider_reuses_meter_by_scope():
    provider = provider_bind._SwappableMeterProvider()

    first = provider.get_meter("scope", "1.0", "schema", {"tenant": "acme"})
    second = provider.get_meter("scope", "1.0", "schema", {"tenant": "acme"})
    different = provider.get_meter("scope", "1.0", "schema", {"tenant": "other"})

    assert second is first
    assert different is not first


def test_swappable_observable_meter_drops_dead_refs_on_provider_change():
    first = _FakeMeterProvider("first")
    provider = provider_bind._SwappableMeterProvider()
    meter = provider.get_meter("scope")
    provider.set_delegate(first)
    meter.create_observable_counter("dead")
    gc.collect()

    provider.set_delegate(_FakeMeterProvider("second"))

    assert len(meter._observable_instruments) == 0


def test_swappable_logger_delegates_emit_and_attributes():
    delegate = _FakeLoggerProvider()
    provider = provider_bind._SwappableLoggerProvider()
    logger = provider.get_logger("scope", version="1.0", schema_url="schema", attributes={"tenant": "acme"})

    provider.set_delegate(delegate)
    logger.emit("record", severity_text="INFO")

    assert logger.logger_id == "fake-logger"
    assert delegate.calls == [
        (
            "get_logger",
            ("scope",),
            {"version": "1.0", "schema_url": "schema", "attributes": {"tenant": "acme"}},
        ),
        ("emit", ("record",), {"severity_text": "INFO"}),
        (
            "get_logger",
            ("scope",),
            {"version": "1.0", "schema_url": "schema", "attributes": {"tenant": "acme"}},
        ),
    ]


def test_bind_global_tracer_provider_installs_and_unbinds_swappable_provider(monkeypatch):
    current = {"provider": trace.ProxyTracerProvider()}
    delegate = _FakeTracerProvider()

    monkeypatch.setattr(provider_bind, "_global_tracer_provider", None)
    monkeypatch.setattr(provider_bind.trace, "get_tracer_provider", lambda: current["provider"])
    monkeypatch.setattr(provider_bind.trace, "set_tracer_provider", lambda provider: current.update(provider=provider))

    assert provider_bind.bind_global_tracer_provider(delegate) is True
    assert provider_bind.bind_global_tracer_provider(delegate) is True
    assert provider_bind._global_tracer_provider.delegate_is(delegate) is True

    provider_bind.unbind_global_tracer_provider(delegate)

    assert provider_bind._global_tracer_provider.delegate_is(delegate) is False


def test_bind_global_provider_sets_delegate_before_publishing():
    calls = []
    current = {"provider": object()}

    class _Swappable:
        def __init__(self):
            self._delegate = None

        def delegate(self):
            return self._delegate

        def set_delegate(self, provider):
            calls.append(("set_delegate", provider))
            self._delegate = provider

    swappable = _Swappable()
    delegate = object()

    def set_current(provider):
        calls.append(("set_current", provider.delegate()))
        current["provider"] = provider

    assert provider_bind._bind_global_provider(
        delegate,
        state_name="_test_global_provider",
        swappable_factory=lambda: swappable,
        get_current=lambda: current["provider"],
        set_current=set_current,
        is_proxy=lambda _provider: True,
    ) is True

    assert calls == [("set_delegate", delegate), ("set_current", delegate)]
    provider_bind.__dict__.pop("_test_global_provider", None)


def test_bind_global_provider_restores_previous_delegate_when_publish_fails():
    previous_delegate = object()
    next_delegate = object()
    current = {"provider": object()}

    class _Swappable:
        def __init__(self):
            self._delegate = previous_delegate

        def delegate(self):
            return self._delegate

        def set_delegate(self, provider):
            self._delegate = provider

    swappable = _Swappable()

    assert provider_bind._bind_global_provider(
        next_delegate,
        state_name="_test_global_provider",
        swappable_factory=lambda: swappable,
        get_current=lambda: current["provider"],
        set_current=lambda _provider: (_ for _ in ()).throw(RuntimeError("locked")),
        is_proxy=lambda _provider: True,
    ) is False

    try:
        assert swappable.delegate() is previous_delegate
    finally:
        provider_bind.__dict__.pop("_test_global_provider", None)


def test_bind_global_meter_provider_installs_and_unbinds_swappable_provider(monkeypatch):
    class _ProxyMeterProvider:
        pass

    current = {"provider": _ProxyMeterProvider()}
    delegate = _FakeMeterProvider("delegate")

    monkeypatch.setattr(provider_bind, "_global_meter_provider", None)
    monkeypatch.setattr(provider_bind.metrics, "get_meter_provider", lambda: current["provider"])
    monkeypatch.setattr(provider_bind.metrics, "set_meter_provider", lambda provider: current.update(provider=provider))

    assert provider_bind.bind_global_meter_provider(delegate) is True
    assert provider_bind.bind_global_meter_provider(delegate) is True
    assert provider_bind._global_meter_provider.delegate_is(delegate) is True

    provider_bind.unbind_global_meter_provider(delegate)

    assert provider_bind._global_meter_provider.delegate_is(delegate) is False


def test_bind_global_logger_provider_installs_and_unbinds_swappable_provider(monkeypatch):
    import opentelemetry._logs as otel_logs

    class ProxyLoggerProvider:
        pass

    current = {"provider": ProxyLoggerProvider()}
    delegate = _FakeLoggerProvider()

    monkeypatch.setattr(provider_bind, "_global_logger_provider", None)
    monkeypatch.setattr(otel_logs, "get_logger_provider", lambda: current["provider"])
    monkeypatch.setattr(otel_logs, "set_logger_provider", lambda provider: current.update(provider=provider))

    assert provider_bind.bind_global_logger_provider(delegate) is True
    assert provider_bind.bind_global_logger_provider(delegate) is True
    assert provider_bind._global_logger_provider.delegate_is(delegate) is True

    provider_bind.unbind_global_logger_provider(delegate)

    assert provider_bind._global_logger_provider.delegate_is(delegate) is False


def test_bind_global_provider_returns_false_when_global_install_fails(monkeypatch):
    monkeypatch.setattr(provider_bind, "_global_tracer_provider", None)
    monkeypatch.setattr(provider_bind.trace, "get_tracer_provider", lambda: trace.ProxyTracerProvider())
    monkeypatch.setattr(
        provider_bind.trace,
        "set_tracer_provider",
        lambda _provider: (_ for _ in ()).throw(RuntimeError("locked")),
    )

    assert provider_bind.bind_global_tracer_provider(object()) is False


def test_proxy_provider_name_detection_accepts_public_and_private_names():
    assert provider_bind._is_proxy_provider(type("_ProxyMeterProvider", (), {})(), "_ProxyMeterProvider") is True
    assert provider_bind._is_proxy_provider(type("ProxyLoggerProvider", (), {})(), "ProxyLoggerProvider") is True
    assert provider_bind._is_proxy_provider(object(), "ProxyLoggerProvider") is False
