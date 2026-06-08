"""PySpark OpenTelemetry instrumentation package."""

import threading
from importlib import import_module

from pyspark_otel._version import __version__

_LAZY_EXPORTS = {
    "explain_config": "pyspark_otel.auto",
    "instrument": "pyspark_otel.auto",
    "instrument_model_serving": "pyspark_otel.model_serving",
    "instrument_sdp": "pyspark_otel.sdp",
    "instrument_streaming": "pyspark_otel.streaming",
    "trace_headers": "pyspark_otel.udf",
    "traced_apply_in_arrow": "pyspark_otel.udf",
    "traced_map_in_pandas": "pyspark_otel.udf",
    "traced_model_serving_predict": "pyspark_otel.model_serving",
    "traced_pandas_udf": "pyspark_otel.udf",
    "traced_spark": "pyspark_otel.context",
    "traced_udf": "pyspark_otel.udf",
    "validate_config": "pyspark_otel.validation",
}
_LAZY_EXPORTS_LOCK = threading.RLock()

__all__ = ["__version__", *_LAZY_EXPORTS.keys()]


def __getattr__(name: str):
    module_name = _LAZY_EXPORTS.get(name)
    if module_name is None:
        raise AttributeError(f"module 'pyspark_otel' has no attribute {name!r}")
    with _LAZY_EXPORTS_LOCK:
        cached = globals().get(name)
        if cached is not None:
            return cached
        value = getattr(import_module(module_name), name)
        globals()[name] = value
        return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
