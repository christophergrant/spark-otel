"""Tests for pyspark_otel.log_export entrypoint behavior."""

import json
import logging

import pytest
from opentelemetry.sdk._logs.export import LogExportResult
from opentelemetry.sdk.resources import Resource

import pyspark_otel.log_export as log_export_mod
from pyspark_otel.log_export import configure_log_export, unconfigure_log_export


class _FakeSparkSession:
    class _Conf:
        def get(self, key):
            raise Exception("not set")

    def __init__(self):
        self.conf = self._Conf()


class _SparkSessionWithConf:
    class _Conf:
        def __init__(self, values):
            self._values = values

        def get(self, key):
            if key in self._values:
                return self._values[key]
            raise Exception("not set")

    def __init__(self, values):
        self.conf = self._Conf(values)


class _FakeLogExporter:
    def __init__(self):
        self.records = []
        self.shutdown_calls = 0

    def export(self, batch):
        self.records.extend(batch)
        return LogExportResult.SUCCESS

    def shutdown(self, *args, **kwargs):
        self.shutdown_calls += 1
        return None

    def force_flush(self, *args, **kwargs):
        return True


def _patch_log_export_setup(monkeypatch, exporter):
    monkeypatch.setattr(
        "pyspark_otel.config.OtelHandle._auto_validate",
        lambda self, raise_on_error=False: None,
    )
    monkeypatch.setattr("pyspark_otel._export_common.resolve_auth_headers", lambda *args, **kwargs: {})
    monkeypatch.setattr(
        "pyspark_otel._resource_build.build_resource",
        lambda *args, **kwargs: Resource.create({"service.name": "test-svc"}),
    )
    monkeypatch.setattr(
        "pyspark_otel._export_common.build_otlp_exporter",
        lambda *args, **kwargs: (exporter, "https://collector.example.com/v1/logs"),
    )


def _record_body(item):
    record = getattr(item, "log_record", item)
    return getattr(record, "body", None)


def _volume_payloads(path):
    payloads = []
    for file_path in sorted(path.glob("logs-*.jsonl")):
        for line in file_path.read_text(encoding="utf-8").splitlines():
            payloads.append(json.loads(line))
    return payloads


def _reset_named_logger(name: str) -> None:
    logger = logging.getLogger(name)
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
    logger.setLevel(logging.NOTSET)
    logger.propagate = True


def test_configure_log_export_defaults_to_root_logger(monkeypatch):
    exporter = _FakeLogExporter()
    _patch_log_export_setup(monkeypatch, exporter)
    spark = _FakeSparkSession()
    root_logger = logging.getLogger()
    default_logger = logging.getLogger("pyspark.otel")
    root_handlers = list(root_logger.handlers)
    root_level = root_logger.level
    default_handlers = list(default_logger.handlers)
    app_logger = logging.getLogger("myapp")
    app_level = app_logger.level
    app_propagate = app_logger.propagate

    try:
        configure_log_export(
            spark,
            destination="main.otel",
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
        )

        assert len(root_logger.handlers) == len(root_handlers) + 1
        assert list(default_logger.handlers) == default_handlers

        app_logger.info("pipeline started")
        log_export_mod._logger_provider.force_flush(timeout_millis=5000)
        assert "pipeline started" in [_record_body(item) for item in exporter.records]
    finally:
        unconfigure_log_export()
        root_logger.setLevel(root_level)
        app_logger.setLevel(app_level)
        app_logger.propagate = app_propagate
        _reset_named_logger("pyspark.otel")


def test_configure_log_export_rolls_back_partial_setup(monkeypatch):
    class FakeLogExporter:
        def export(self, _batch):
            return None

        def shutdown(self, *args, **kwargs):
            return None

        def force_flush(self, *args, **kwargs):
            return True

    monkeypatch.setattr(
        "pyspark_otel.config.OtelHandle._auto_validate",
        lambda self, raise_on_error=False: None,
    )
    monkeypatch.setattr("pyspark_otel._export_common.resolve_auth_headers", lambda *args, **kwargs: {})
    monkeypatch.setattr("pyspark_otel._resource_build.build_resource", lambda *args, **kwargs: Resource.create({}))
    monkeypatch.setattr(
        "pyspark_otel._export_common.build_otlp_exporter",
        lambda *args, **kwargs: (FakeLogExporter(), "https://collector.example.com/v1/logs"),
    )
    monkeypatch.setattr("pyspark_otel._export_common.shutdown_provider", lambda provider: None)
    monkeypatch.setattr(
        "pyspark_otel._export_common.bind_global_logger_provider",
        lambda provider: (_ for _ in ()).throw(RuntimeError("boom")),
    )

    spark = _FakeSparkSession()

    import pytest

    with pytest.raises(RuntimeError, match="boom"):
        configure_log_export(
            spark,
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
        )

    assert log_export_mod._logger_provider is None
    assert log_export_mod._handler is None


def test_configure_log_export_rolls_back_when_auto_validate_fails(monkeypatch):
    monkeypatch.setattr(
        "pyspark_otel.config.OtelHandle._auto_validate",
        lambda self, raise_on_error=False: (_ for _ in ()).throw(RuntimeError("bad validation")),
    )
    monkeypatch.setattr("pyspark_otel._export_common.resolve_auth_headers", lambda *args, **kwargs: {})
    monkeypatch.setattr("pyspark_otel._resource_build.build_resource", lambda *args, **kwargs: Resource.create({}))

    spark = _FakeSparkSession()

    import pytest

    with pytest.raises(RuntimeError, match="bad validation"):
        configure_log_export(
            spark,
            endpoint="https://collector.example.com/api/2.0/otel",
            validation="raise",
            create_tables=False,
        )

    assert log_export_mod._logger_provider is None
    assert log_export_mod._handler is None


def test_configure_log_export_shuts_down_primary_exporter_when_failure_exporter_build_fails(
    monkeypatch,
    tmp_path,
):
    class _TrackingExporter(_FakeLogExporter):
        pass

    primary_exporter = _TrackingExporter()
    calls = []

    def build_exporter(_plan, **_kwargs):
        calls.append(_plan.signal)
        if len(calls) == 1:
            return primary_exporter, "https://collector.example.com/v1/logs"
        raise RuntimeError("failure exporter failed")

    monkeypatch.setattr(
        "pyspark_otel.config.OtelHandle._auto_validate",
        lambda self, raise_on_error=False: None,
    )
    monkeypatch.setattr("pyspark_otel._export_common.resolve_auth_headers", lambda *args, **kwargs: {})
    monkeypatch.setattr("pyspark_otel._resource_build.build_resource", lambda *args, **kwargs: Resource.create({}))
    monkeypatch.setattr("pyspark_otel._export_common.build_otlp_exporter_from_plan", build_exporter)

    with pytest.raises(RuntimeError, match="failure exporter failed"):
        configure_log_export(
            _FakeSparkSession(),
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
            failure_log_dir=tmp_path,
        )

    assert primary_exporter.shutdown_calls == 1
    assert log_export_mod._logger_provider is None


def test_configure_log_export_uses_local_provider_when_global_provider_is_owned(monkeypatch):
    captured = {}

    class _FakeLoggingHandler(logging.Handler):
        def __init__(self, *, level, logger_provider):
            super().__init__(level)
            captured["logger_provider"] = logger_provider

    monkeypatch.setattr(
        "pyspark_otel.config.OtelHandle._auto_validate",
        lambda self, raise_on_error=False: None,
    )
    monkeypatch.setattr("pyspark_otel._export_common.resolve_auth_headers", lambda *args, **kwargs: {})
    monkeypatch.setattr("pyspark_otel._resource_build.build_resource", lambda *args, **kwargs: Resource.create({}))
    monkeypatch.setattr("pyspark_otel._export_common.bind_global_logger_provider", lambda provider: False)
    monkeypatch.setattr("opentelemetry.sdk._logs.LoggingHandler", _FakeLoggingHandler)

    spark = _FakeSparkSession()
    configure_log_export(
        spark,
        endpoint="https://collector.example.com/api/2.0/otel",
        create_tables=False,
    )

    try:
        assert captured["logger_provider"] is log_export_mod._logger_provider
    finally:
        unconfigure_log_export()


def test_unconfigure_is_idempotent():
    unconfigure_log_export()
    unconfigure_log_export()


def test_exported_log_filter_skips_internal_noise_by_default():
    export_filter = log_export_mod._ExportedLogFilter()

    assert export_filter.filter(logging.makeLogRecord({"name": "my.app"})) is True
    assert (
        export_filter.filter(logging.makeLogRecord({"name": "opentelemetry.exporter.otlp.proto.http.trace_exporter"}))
        is False
    )
    assert export_filter.filter(logging.makeLogRecord({"name": "pyspark.otel.startup"})) is False


def test_exported_log_filter_allows_explicit_targeted_logger():
    export_filter = log_export_mod._ExportedLogFilter(allowed_logger_name="pyspark.otel.release_gate.autostart")

    assert export_filter.filter(logging.makeLogRecord({"name": "pyspark.otel.release_gate.autostart"})) is True
    assert export_filter.filter(logging.makeLogRecord({"name": "pyspark.otel.startup"})) is False


def test_configure_log_export_routes_failure_logs_to_volume_without_user_handlers(monkeypatch, tmp_path):
    exporter = _FakeLogExporter()
    _patch_log_export_setup(monkeypatch, exporter)
    logger_name = "tests.log_export.failure_route"
    test_logger = logging.getLogger(logger_name)
    test_logger.propagate = False

    try:
        configure_log_export(
            None,
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
            logger_name=logger_name,
            level=logging.DEBUG,
            failure_log_dir=tmp_path,
            failure_min_level="ERROR",
        )

        test_logger.warning("batched warning")
        test_logger.error("critical failure")
        log_export_mod._logger_provider.force_flush(timeout_millis=5000)

        bodies = [_record_body(item) for item in exporter.records]
        assert bodies.count("batched warning") == 1
        assert bodies.count("critical failure") == 1

        payloads = _volume_payloads(tmp_path)
        assert [payload["body"] for payload in payloads] == ["critical failure"]
        assert payloads[0]["severity_text"] == "ERROR"
        assert payloads[0]["resource"]["service.name"] == "test-svc"
        assert log_export_mod._failure_handler is not None
        assert log_export_mod._failure_hooks is not None
    finally:
        unconfigure_log_export()
        _reset_named_logger(logger_name)


def test_failure_volume_write_happens_before_sync_otlp_export(monkeypatch, tmp_path):
    primary_exporter = _FakeLogExporter()
    seen_volume_bodies_at_failure_export = []

    class _InspectingFailureExporter(_FakeLogExporter):
        def export(self, batch):
            seen_volume_bodies_at_failure_export.extend(
                payload["body"] for payload in _volume_payloads(tmp_path)
            )
            return super().export(batch)

    failure_exporter = _InspectingFailureExporter()
    build_calls = []

    def build_exporter(_plan, **_kwargs):
        build_calls.append(_plan.signal)
        if len(build_calls) == 1:
            return primary_exporter, "https://collector.example.com/v1/logs"
        return failure_exporter, "https://collector.example.com/v1/logs"

    monkeypatch.setattr(
        "pyspark_otel.config.OtelHandle._auto_validate",
        lambda self, raise_on_error=False: None,
    )
    monkeypatch.setattr("pyspark_otel._export_common.resolve_auth_headers", lambda *args, **kwargs: {})
    monkeypatch.setattr(
        "pyspark_otel._resource_build.build_resource",
        lambda *args, **kwargs: Resource.create({"service.name": "test-svc"}),
    )
    monkeypatch.setattr("pyspark_otel._export_common.build_otlp_exporter_from_plan", build_exporter)
    logger_name = "tests.log_export.failure_order"
    test_logger = logging.getLogger(logger_name)
    test_logger.propagate = False

    try:
        configure_log_export(
            None,
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
            logger_name=logger_name,
            level=logging.DEBUG,
            failure_log_dir=tmp_path,
            failure_min_level="ERROR",
        )

        test_logger.error("critical failure")

        assert seen_volume_bodies_at_failure_export == ["critical failure"]
        assert [payload["body"] for payload in _volume_payloads(tmp_path)] == ["critical failure"]
        assert [_record_body(item) for item in failure_exporter.records] == ["critical failure"]
    finally:
        unconfigure_log_export()
        _reset_named_logger(logger_name)


def test_configure_log_export_keeps_error_in_batch_when_failure_volume_is_disabled(monkeypatch):
    exporter = _FakeLogExporter()
    _patch_log_export_setup(monkeypatch, exporter)
    logger_name = "tests.log_export.batch_only"
    test_logger = logging.getLogger(logger_name)
    test_logger.propagate = False

    try:
        configure_log_export(
            None,
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
            logger_name=logger_name,
            level=logging.DEBUG,
        )

        test_logger.error("batched error")
        log_export_mod._logger_provider.force_flush(timeout_millis=5000)

        assert "batched error" in [_record_body(item) for item in exporter.records]
        assert log_export_mod._failure_handler is None
        assert log_export_mod._failure_hooks is None
    finally:
        unconfigure_log_export()
        _reset_named_logger(logger_name)


def test_configure_log_export_reads_failure_volume_policy_from_spark_conf(monkeypatch, tmp_path):
    exporter = _FakeLogExporter()
    _patch_log_export_setup(monkeypatch, exporter)
    spark = _SparkSessionWithConf(
        {
            "spark.otel.logs.failure.path": str(tmp_path),
            "spark.otel.logs.failure.min_level": "WARNING",
        }
    )
    logger_name = "tests.log_export.conf_route"
    test_logger = logging.getLogger(logger_name)
    test_logger.propagate = False

    try:
        configure_log_export(
            spark,
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
            logger_name=logger_name,
            level=logging.DEBUG,
        )

        test_logger.info("batch info")
        test_logger.warning("critical warning")
        log_export_mod._logger_provider.force_flush(timeout_millis=5000)

        bodies = [_record_body(item) for item in exporter.records]
        assert bodies.count("batch info") == 1
        assert bodies.count("critical warning") == 1
        assert [payload["body"] for payload in _volume_payloads(tmp_path)] == ["critical warning"]
        assert log_export_mod._failure_hooks is not None
    finally:
        unconfigure_log_export()
        _reset_named_logger(logger_name)


def test_configure_log_export_reads_failure_volume_policy_from_env(monkeypatch, tmp_path):
    exporter = _FakeLogExporter()
    _patch_log_export_setup(monkeypatch, exporter)
    monkeypatch.setenv("PYSPARK_OTEL_FAILURE_LOG_DIR", str(tmp_path))
    monkeypatch.setenv("PYSPARK_OTEL_FAILURE_MIN_LEVEL", "ERROR")
    logger_name = "tests.log_export.env_route"
    test_logger = logging.getLogger(logger_name)
    test_logger.propagate = False

    try:
        configure_log_export(
            None,
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
            logger_name=logger_name,
            level=logging.DEBUG,
        )

        test_logger.warning("batch warning")
        test_logger.error("env critical")
        log_export_mod._logger_provider.force_flush(timeout_millis=5000)

        bodies = [_record_body(item) for item in exporter.records]
        assert bodies.count("batch warning") == 1
        assert bodies.count("env critical") == 1
        assert [payload["body"] for payload in _volume_payloads(tmp_path)] == ["env critical"]
        assert log_export_mod._failure_hooks is not None
    finally:
        unconfigure_log_export()
        _reset_named_logger(logger_name)


def test_failure_hooks_log_unhandled_exception_to_failure_volume(monkeypatch, tmp_path):
    exporter = _FakeLogExporter()
    old_hook_calls = []
    monkeypatch.setattr(log_export_mod.sys, "excepthook", lambda *args: old_hook_calls.append(args))
    _patch_log_export_setup(monkeypatch, exporter)
    logger_name = "tests.log_export.failure_hooks"
    test_logger = logging.getLogger(logger_name)
    test_logger.propagate = False

    try:
        configure_log_export(
            None,
            endpoint="https://collector.example.com/api/2.0/otel",
            create_tables=False,
            logger_name=logger_name,
            level=logging.DEBUG,
            failure_log_dir=tmp_path,
            failure_min_level=logging.ERROR,
        )

        exc = RuntimeError("boom")
        log_export_mod._failure_hooks._handle_sys_excepthook(RuntimeError, exc, None)

        assert old_hook_calls == [(RuntimeError, exc, None)]
        payloads = _volume_payloads(tmp_path)
        assert [payload["body"] for payload in payloads] == ["Unhandled Python exception"]
        assert payloads[0]["severity_text"] == "CRITICAL"
        assert "Unhandled Python exception" in [_record_body(item) for item in exporter.records]
    finally:
        unconfigure_log_export()
        _reset_named_logger(logger_name)


def test_unconfigure_log_export_restores_failure_hooks_and_removes_failure_handler(monkeypatch, tmp_path):
    exporter = _FakeLogExporter()
    old_excepthook = log_export_mod.sys.excepthook
    _patch_log_export_setup(monkeypatch, exporter)

    configure_log_export(
        None,
        endpoint="https://collector.example.com/api/2.0/otel",
        create_tables=False,
        logger_name="tests.log_export.hook_restore",
        failure_log_dir=tmp_path,
    )
    assert log_export_mod.sys.excepthook is not old_excepthook

    unconfigure_log_export()

    assert log_export_mod.sys.excepthook is old_excepthook
    assert log_export_mod._failure_handler is None
    assert log_export_mod._failure_hooks is None
