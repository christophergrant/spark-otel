"""Tests for the package-level public API."""

import threading
import time
from types import ModuleType

import pyspark_otel
from pyspark_otel import _version as version_mod


def test_package_root_exports_documented_runtime_api_lazily():
    assert isinstance(pyspark_otel.__version__, str)
    assert pyspark_otel.__version__
    assert version_mod._version_from_pyproject()
    expected = {
        "__version__",
        "explain_config",
        "instrument",
        "instrument_model_serving",
        "instrument_sdp",
        "instrument_streaming",
        "trace_headers",
        "traced_apply_in_arrow",
        "traced_map_in_pandas",
        "traced_model_serving_predict",
        "traced_pandas_udf",
        "traced_spark",
        "traced_udf",
    }
    assert expected.issubset(set(pyspark_otel.__all__))
    assert expected.issubset(set(dir(pyspark_otel)))
    assert pyspark_otel.instrument.__module__ == "pyspark_otel.auto"
    assert pyspark_otel.explain_config.__module__ == "pyspark_otel.auto"
    assert "configure_log_export" not in pyspark_otel.__all__
    assert "OtelConfig" not in pyspark_otel.__all__
    assert "stop_sdp" not in pyspark_otel.__all__
    assert "uninstrument" not in pyspark_otel.__all__
    assert "uninstrument_model_serving" not in pyspark_otel.__all__
    assert "uninstrument_streaming" not in pyspark_otel.__all__


def test_version_from_pyproject_falls_back_on_malformed_toml(monkeypatch, tmp_path):
    package_dir = tmp_path / "pyspark_otel"
    package_dir.mkdir()
    version_file = package_dir / "_version.py"
    version_file.write_text("", encoding="utf-8")
    (tmp_path / "pyproject.toml").write_text("[project\n", encoding="utf-8")
    monkeypatch.setattr(version_mod, "__file__", str(version_file))

    assert version_mod._version_from_pyproject() == "0+unknown"


def test_package_lazy_getattr_caches_imports_thread_safely(monkeypatch):
    fake_module = ModuleType("fake_lazy_module")
    fake_value = object()
    fake_module.threaded_fake = fake_value
    calls = []
    results = []
    start = threading.Barrier(8)

    def fake_import(module_name):
        calls.append(module_name)
        time.sleep(0.02)
        return fake_module

    monkeypatch.setitem(pyspark_otel._LAZY_EXPORTS, "threaded_fake", "fake_lazy_module")
    pyspark_otel.__dict__.pop("threaded_fake", None)
    monkeypatch.setattr(pyspark_otel, "import_module", fake_import)

    def load_attr():
        start.wait()
        results.append(pyspark_otel.__getattr__("threaded_fake"))

    threads = [threading.Thread(target=load_attr) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert results == [fake_value] * 8
    assert calls == ["fake_lazy_module"]


def test_package_root_volume_log_export_writes_jsonl(tmp_path):
    import json
    import logging

    from pyspark_otel.volume_export import configure_volume_log_export, unconfigure_volume_log_export

    logger = logging.getLogger("package.api.volume")
    handler = configure_volume_log_export(tmp_path, logger_name=logger.name)
    try:
        logger.info("hello volume")
    finally:
        unconfigure_volume_log_export()

    assert handler is not None
    files = list(tmp_path.glob("logs-*.jsonl"))
    assert len(files) == 1
    payload = json.loads(files[0].read_text())
    assert payload["body"] == "hello volume"
    assert payload["attributes"]["logger.name"] == logger.name


def test_volume_log_dir_does_not_use_os_access_precheck(monkeypatch, tmp_path):
    from pyspark_otel.volume_export import _normalize_dir

    monkeypatch.setattr("pyspark_otel.volume_export.os.access", lambda *_args: False)

    assert _normalize_dir(tmp_path) == tmp_path
