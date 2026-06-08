"""Import-boundary tests for optional runtime dependencies."""

from __future__ import annotations

import importlib
import importlib.abc
import sys
from contextlib import contextmanager


def _matches_prefix(name: str, prefixes: tuple[str, ...]) -> bool:
    return any(name == prefix or name.startswith(prefix + ".") for prefix in prefixes)


def _restore_parent_module_attrs(module_names) -> None:
    for name in sorted(module_names, key=lambda item: item.count(".")):
        if "." not in name:
            continue
        parent_name, attr_name = name.rsplit(".", 1)
        parent = sys.modules.get(parent_name)
        child = sys.modules.get(name)
        if parent is not None and child is not None:
            setattr(parent, attr_name, child)


class _BlockedImportFinder(importlib.abc.MetaPathFinder):
    def __init__(self, prefixes: tuple[str, ...]):
        self._prefixes = prefixes

    def find_spec(self, fullname, path, target=None):
        if _matches_prefix(fullname, self._prefixes):
            raise ImportError(f"blocked optional dependency for test: {fullname}")
        return None


@contextmanager
def _without_loaded_modules(*prefixes: str):
    saved = {
        name: module
        for name, module in list(sys.modules.items())
        if _matches_prefix(name, prefixes)
    }
    for name in sorted(saved, reverse=True):
        sys.modules.pop(name, None)

    try:
        yield
    finally:
        for name in list(sys.modules):
            if _matches_prefix(name, prefixes):
                sys.modules.pop(name, None)
        sys.modules.update(saved)
        _restore_parent_module_attrs(saved)


@contextmanager
def _blocked_imports(*prefixes: str):
    finder = _BlockedImportFinder(prefixes)
    sys.meta_path.insert(0, finder)
    try:
        yield
    finally:
        sys.meta_path.remove(finder)


def test_package_import_does_not_require_connect_or_spark_runtime_dependencies():
    blocked = ("grpc", "pyspark", "databricks.connect", "opentelemetry.exporter.otlp")

    with _without_loaded_modules("pyspark_otel", *blocked), _blocked_imports(*blocked):
        package = importlib.import_module("pyspark_otel")

    assert package.__version__


def test_connect_imports_without_grpcio():
    with _without_loaded_modules("pyspark_otel.connect", "grpc"), _blocked_imports("grpc"):
        connect_mod = importlib.import_module("pyspark_otel.connect")

    assert connect_mod.grpc is None
    assert connect_mod.instrument_connect(object()) is None


def test_sdp_imports_without_otlp_exporters():
    blocked = ("opentelemetry.exporter.otlp",)

    with _without_loaded_modules("pyspark_otel.sdp", *blocked), _blocked_imports(*blocked):
        sdp_mod = importlib.import_module("pyspark_otel.sdp")

    assert callable(sdp_mod.instrument_sdp)
    assert callable(sdp_mod.stop_sdp)


def test_signal_export_modules_defer_otlp_exporter_imports():
    blocked = ("opentelemetry.exporter.otlp",)
    modules = (
        "pyspark_otel._otlp_exporter",
        "pyspark_otel.trace_export",
        "pyspark_otel.metric_export",
        "pyspark_otel.log_export",
    )

    with _without_loaded_modules(*modules, *blocked), _blocked_imports(*blocked):
        imported = [importlib.import_module(name) for name in modules]

    assert all(module is not None for module in imported)
