"""Helpers for swappable global OpenTelemetry providers."""

from __future__ import annotations

import threading
import weakref
from collections.abc import Mapping
from contextlib import contextmanager

from opentelemetry import metrics, trace
from opentelemetry._logs import Logger, LoggerProvider

_global_provider_lock = threading.RLock()
_global_tracer_provider = None
_global_meter_provider = None
_global_logger_provider = None


def _attributes_key(attributes):
    if attributes is None:
        return None
    if isinstance(attributes, Mapping):
        return tuple(sorted((str(key), repr(value)) for key, value in attributes.items()))
    try:
        return tuple(repr(item) for item in attributes)
    except TypeError:
        return repr(attributes)


class _SwappableDelegateMixin:
    def _init_delegate(self, default_provider_factory) -> None:
        self._lock = threading.RLock()
        self._default_provider_factory = default_provider_factory
        self._delegate_provider = default_provider_factory()
        self._generation = 0

    def delegate(self):
        with self._lock:
            return self._delegate_provider

    def current_state(self):
        with self._lock:
            return self._generation, self._delegate_provider

    def set_delegate(self, provider) -> None:
        with self._lock:
            self._delegate_provider = provider or self._default_provider_factory()
            self._generation += 1

    def delegate_is(self, provider) -> bool:
        with self._lock:
            return self._delegate_provider is provider


class _SwappableTracer(trace.Tracer):
    def __init__(self, provider, name: str, version=None, schema_url=None, attributes=None) -> None:
        self._provider = provider
        self._name = name
        self._version = version
        self._schema_url = schema_url
        self._attributes = attributes
        self._generation = -1
        self._delegate_tracer = None

    def _delegate(self):
        generation, delegate_provider = self._provider.current_state()
        if self._delegate_tracer is None or self._generation != generation:
            self._delegate_tracer = delegate_provider.get_tracer(
                self._name,
                instrumenting_library_version=self._version,
                schema_url=self._schema_url,
                attributes=self._attributes,
            )
            self._generation = generation
        return self._delegate_tracer

    def start_span(self, *args, **kwargs):
        return self._delegate().start_span(*args, **kwargs)

    @contextmanager
    def start_as_current_span(self, *args, **kwargs):
        with self._delegate().start_as_current_span(*args, **kwargs) as span:
            yield span


class _SwappableTracerProvider(trace.TracerProvider):
    def __init__(self) -> None:
        self._delegate = _SwappableDelegateMixin()
        self._delegate._init_delegate(trace.NoOpTracerProvider)

    def delegate(self):
        return self._delegate.delegate()

    def current_state(self):
        return self._delegate.current_state()

    def set_delegate(self, provider) -> None:
        self._delegate.set_delegate(provider)

    def delegate_is(self, provider) -> bool:
        return self._delegate.delegate_is(provider)

    def get_tracer(
        self,
        instrumenting_module_name: str,
        instrumenting_library_version=None,
        schema_url=None,
        attributes=None,
    ):
        return _SwappableTracer(self, instrumenting_module_name, instrumenting_library_version, schema_url, attributes)


class _SwappableMetricInstrument:
    def __init__(self, meter, factory_name: str, args: tuple, kwargs: dict, *, observable: bool = False) -> None:
        self._meter = meter
        self._factory_name = factory_name
        self._args = args
        self._kwargs = kwargs
        self._observable = observable
        self._generation = -1
        self._delegate = None

    def _ensure_delegate(self):
        generation, delegate_meter = self._meter.current_meter()
        if self._delegate is None or self._generation != generation:
            self._delegate = getattr(delegate_meter, self._factory_name)(*self._args, **self._kwargs)
            self._generation = generation
        return self._delegate

    def on_provider_changed(self) -> None:
        self._generation = -1
        self._delegate = None
        if self._observable:
            self._ensure_delegate()

    def __getattr__(self, name: str):
        return getattr(self._ensure_delegate(), name)


class _SwappableMeter(metrics.Meter):
    def __init__(self, provider, name: str, version=None, schema_url=None, attributes=None) -> None:
        self._provider = provider
        self._name = name
        self._version = version
        self._schema_url = schema_url
        self._attributes = attributes
        self._generation = -1
        self._delegate = None
        self._observable_instruments: weakref.WeakSet[_SwappableMetricInstrument] = weakref.WeakSet()

    @property
    def name(self) -> str:
        return self._name

    @property
    def version(self):
        return self._version

    @property
    def schema_url(self):
        return self._schema_url

    def current_meter(self):
        generation, delegate_provider = self._provider.current_state()
        if self._delegate is None or self._generation != generation:
            self._delegate = delegate_provider.get_meter(
                self._name,
                version=self._version,
                schema_url=self._schema_url,
                attributes=self._attributes,
            )
            self._generation = generation
        return self._generation, self._delegate

    def on_provider_changed(self) -> None:
        self._generation = -1
        self._delegate = None
        for instrument in list(self._observable_instruments):
            instrument.on_provider_changed()

    def _new_instrument(self, factory_name: str, *args, observable: bool = False, **kwargs):
        instrument = _SwappableMetricInstrument(self, factory_name, args, kwargs, observable=observable)
        if observable:
            self._observable_instruments.add(instrument)
            instrument.on_provider_changed()
        return instrument

    def create_counter(self, name: str, unit: str = "", description: str = ""):
        return self._new_instrument("create_counter", name, unit, description)

    def create_up_down_counter(self, name: str, unit: str = "", description: str = ""):
        return self._new_instrument("create_up_down_counter", name, unit, description)

    def create_histogram(
        self,
        name: str,
        unit: str = "",
        description: str = "",
        *,
        explicit_bucket_boundaries_advisory=None,
    ):
        return self._new_instrument("create_histogram", name, unit, description,
                                    explicit_bucket_boundaries_advisory=explicit_bucket_boundaries_advisory)

    def create_gauge(self, name: str, unit: str = "", description: str = ""):
        return self._new_instrument("create_gauge", name, unit, description)

    def _new_observable_instrument(
        self,
        factory_name: str,
        name: str,
        callbacks=None,
        unit: str = "",
        description: str = "",
    ):
        return self._new_instrument(
            factory_name,
            name,
            callbacks=callbacks,
            unit=unit,
            description=description,
            observable=True,
        )

    def create_observable_counter(self, name: str, callbacks=None, unit: str = "", description: str = ""):
        return self._new_observable_instrument("create_observable_counter", name, callbacks, unit, description)

    def create_observable_up_down_counter(self, name: str, callbacks=None, unit: str = "", description: str = ""):
        return self._new_observable_instrument("create_observable_up_down_counter", name, callbacks, unit, description)

    def create_observable_gauge(self, name: str, callbacks=None, unit: str = "", description: str = ""):
        return self._new_observable_instrument("create_observable_gauge", name, callbacks, unit, description)


class _SwappableMeterProvider(metrics.MeterProvider):
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._delegate_provider = metrics.NoOpMeterProvider()
        self._generation = 0
        self._meters: dict[tuple, _SwappableMeter] = {}

    def current_state(self):
        with self._lock:
            return self._generation, self._delegate_provider

    def delegate(self):
        with self._lock:
            return self._delegate_provider

    def set_delegate(self, provider) -> None:
        with self._lock:
            self._delegate_provider = provider or metrics.NoOpMeterProvider()
            self._generation += 1
            meters = list(self._meters.values())

        for meter in meters:
            meter.on_provider_changed()

    def delegate_is(self, provider) -> bool:
        with self._lock:
            return self._delegate_provider is provider

    def get_meter(self, name: str, version=None, schema_url=None, attributes=None):
        key = (name, version, schema_url, _attributes_key(attributes))
        with self._lock:
            meter = self._meters.get(key)
            if meter is not None:
                return meter
            meter = _SwappableMeter(self, name, version, schema_url, attributes)
            self._meters[key] = meter
        return meter


class _SwappableLogger(Logger):
    def __init__(self, provider, name: str, version=None, schema_url=None, attributes=None) -> None:
        self._provider = provider
        self._name = name
        self._version = version
        self._schema_url = schema_url
        self._attributes = attributes

    def _delegate(self):
        return self._provider.delegate().get_logger(
            self._name,
            version=self._version,
            schema_url=self._schema_url,
            attributes=self._attributes,
        )

    def emit(self, *args, **kwargs) -> None:
        self._delegate().emit(*args, **kwargs)

    def __getattr__(self, name: str):
        return getattr(self._delegate(), name)


class _SwappableLoggerProvider(LoggerProvider):
    def __init__(self) -> None:
        from opentelemetry._logs import NoOpLoggerProvider

        self._delegate = _SwappableDelegateMixin()
        self._delegate._init_delegate(NoOpLoggerProvider)

    def delegate(self):
        return self._delegate.delegate()

    def set_delegate(self, provider) -> None:
        self._delegate.set_delegate(provider)

    def delegate_is(self, provider) -> bool:
        return self._delegate.delegate_is(provider)

    def get_logger(self, name: str, version=None, schema_url=None, attributes=None):
        return _SwappableLogger(self, name, version, schema_url, attributes)


def bind_global_tracer_provider(provider) -> bool:
    """Install a stable global tracer provider once and swap its delegate."""
    return _bind_global_provider(
        provider,
        state_name="_global_tracer_provider",
        swappable_factory=_SwappableTracerProvider,
        get_current=trace.get_tracer_provider,
        set_current=trace.set_tracer_provider,
        is_proxy=_is_tracer_proxy_provider,
    )


def unbind_global_tracer_provider(provider) -> None:
    _unbind_global_provider(provider, "_global_tracer_provider")


def bind_global_meter_provider(provider) -> bool:
    """Install a stable global meter provider once and swap its delegate."""
    return _bind_global_provider(
        provider,
        state_name="_global_meter_provider",
        swappable_factory=_SwappableMeterProvider,
        get_current=metrics.get_meter_provider,
        set_current=metrics.set_meter_provider,
        is_proxy=lambda current: _is_proxy_provider(current, "_ProxyMeterProvider", "ProxyMeterProvider"),
    )


def unbind_global_meter_provider(provider) -> None:
    _unbind_global_provider(provider, "_global_meter_provider")


def bind_global_logger_provider(provider) -> bool:
    """Install a stable global logger provider once and swap its delegate."""
    return _bind_global_provider(
        provider,
        state_name="_global_logger_provider",
        swappable_factory=_SwappableLoggerProvider,
        get_current=_get_logger_provider,
        set_current=_set_logger_provider,
        is_proxy=lambda current: _is_proxy_provider(current, "ProxyLoggerProvider", "_ProxyLoggerProvider"),
    )


def unbind_global_logger_provider(provider) -> None:
    _unbind_global_provider(provider, "_global_logger_provider")


def _bind_global_provider(
    provider,
    *,
    state_name: str,
    swappable_factory,
    get_current,
    set_current,
    is_proxy,
) -> bool:
    with _global_provider_lock:
        swappable_provider = globals().get(state_name)
        if swappable_provider is None:
            swappable_provider = swappable_factory()
            globals()[state_name] = swappable_provider

        current_provider = get_current()
        if current_provider is swappable_provider:
            swappable_provider.set_delegate(provider)
            return True

        if not is_proxy(current_provider):
            return False
        previous_delegate = swappable_provider.delegate()
        swappable_provider.set_delegate(provider)
        try:
            set_current(swappable_provider)
        except Exception:
            swappable_provider.set_delegate(previous_delegate)
            return False

        if get_current() is swappable_provider:
            return True
        swappable_provider.set_delegate(previous_delegate)
        return False


def _unbind_global_provider(provider, state_name: str) -> None:
    with _global_provider_lock:
        swappable_provider = globals().get(state_name)
        if swappable_provider is not None and swappable_provider.delegate_is(provider):
            swappable_provider.set_delegate(None)


def _is_tracer_proxy_provider(provider) -> bool:
    proxy_type = getattr(trace, "ProxyTracerProvider", None)
    return proxy_type is not None and isinstance(provider, proxy_type)


def _get_logger_provider():
    from opentelemetry._logs import get_logger_provider

    return get_logger_provider()


def _set_logger_provider(provider) -> None:
    from opentelemetry._logs import set_logger_provider

    set_logger_provider(provider)


def _is_proxy_provider(provider, *class_names: str) -> bool:
    provider_type = type(provider)
    names = {provider_type.__name__, provider_type.__qualname__}
    return any(name in names for name in class_names)
