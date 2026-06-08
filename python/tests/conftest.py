"""Shared test fixtures and utilities."""

import sys
import threading
from pathlib import Path

import pytest
from opentelemetry import trace
from opentelemetry._logs import _internal as logs_internal
from opentelemetry.metrics import _internal as metrics_internal
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanExportResult

_TOOLS_PATH = Path(__file__).resolve().parents[1] / "tools"
if str(_TOOLS_PATH) not in sys.path:
    sys.path.insert(0, str(_TOOLS_PATH))


class InMemorySpanExporter(SpanExporter):
    """Simple in-memory exporter for tests."""

    def __init__(self):
        self._spans: list[ReadableSpan] = []
        self._lock = threading.Lock()

    def export(self, spans):
        with self._lock:
            self._spans.extend(spans)
        return SpanExportResult.SUCCESS

    def shutdown(self):
        pass

    def force_flush(self, timeout_millis=0):
        return True

    def get_finished_spans(self) -> list[ReadableSpan]:
        with self._lock:
            return list(self._spans)

    def clear(self):
        with self._lock:
            self._spans.clear()


def _reset_otel_globals():
    """Reset global OTel provider state between tests.

    Uses internal attributes because the public API deliberately prevents
    resetting the global provider. Pin to OTel SDK internals and keep this
    in one place so upgrades only require a single fix.
    """
    trace._TRACER_PROVIDER = None
    if hasattr(trace, "_TRACER_PROVIDER_SET_ONCE"):
        trace._TRACER_PROVIDER_SET_ONCE._done = False
    metrics_internal._METER_PROVIDER = None
    if hasattr(metrics_internal, "_METER_PROVIDER_SET_ONCE"):
        metrics_internal._METER_PROVIDER_SET_ONCE._done = False
    proxy_meter_provider = getattr(metrics_internal, "_PROXY_METER_PROVIDER", None)
    if proxy_meter_provider is not None:
        if hasattr(proxy_meter_provider, "_meters"):
            proxy_meter_provider._meters = []
        if hasattr(proxy_meter_provider, "_real_meter_provider"):
            proxy_meter_provider._real_meter_provider = None
    logs_internal._LOGGER_PROVIDER = None
    if hasattr(logs_internal, "_LOGGER_PROVIDER_SET_ONCE"):
        logs_internal._LOGGER_PROVIDER_SET_ONCE._done = False


def _reset_pyspark_otel_globals():
    """Clear pyspark_otel module globals that can leak across tests."""
    try:
        import pyspark_otel._provider_bind as provider_bind

        provider_bind._global_tracer_provider = None
        provider_bind._global_meter_provider = None
        provider_bind._global_logger_provider = None
    except Exception:
        pass

    try:
        import pyspark_otel.connect as connect_mod

        connect_mod._session_states.clear()
    except Exception:
        pass

    for module_name, attrs in (
        ("pyspark_otel.log_export", ("_handler", "_failure_handler", "_failure_hooks", "_logger_provider")),
        ("pyspark_otel.metric_export", ("_meter_provider",)),
        ("pyspark_otel.trace_export", ("_tracer_provider",)),
    ):
        try:
            module = __import__(module_name, fromlist=["_"])
            if module_name == "pyspark_otel.log_export":
                try:
                    module.unconfigure_log_export()
                except Exception:
                    pass
            for attr in attrs:
                setattr(module, attr, None)
        except Exception:
            pass


@pytest.fixture(autouse=True)
def clean_otel_globals():
    """Keep OTel provider singletons from coupling unrelated unit tests."""
    _reset_pyspark_otel_globals()
    _reset_otel_globals()
    yield
    _reset_otel_globals()
    _reset_pyspark_otel_globals()


@pytest.fixture
def otel_env():
    """Configure a fresh TracerProvider with InMemorySpanExporter per test."""
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    yield exporter
    provider.shutdown()
    exporter.clear()
