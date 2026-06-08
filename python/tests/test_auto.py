"""Tests for pyspark_otel.auto — automatic instrumentation."""

import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from opentelemetry import trace
from opentelemetry.trace import SpanKind

import pyspark_otel.auto as auto_mod
from pyspark_otel._version import __version__
from pyspark_otel.hooks import configure_instrumentation_hooks, reset_instrumentation_hooks
from pyspark_otel.telemetry_schema import TELEMETRY_SCHEMA_URL
from tests.fakes import FakeTaggedSparkSession as FakeSparkSession

_AUTO_PATCH_SURFACE = {
    "DataFrame": {
        "implementation": auto_mod._DATAFRAME_ACTIONS,
        "methods": (
            "collect",
            "count",
            "first",
            "head",
            "take",
            "tail",
            "toPandas",
            "toArrow",
            "toLocalIterator",
            "show",
            "foreach",
            "foreachPartition",
            "isEmpty",
            "approxQuantile",
            "corr",
            "cov",
        ),
        "operation_prefix": "",
        "session_source": "sparkSession",
    },
    "DataFrameWriter": {
        "implementation": auto_mod._DATAFRAME_WRITER_ACTIONS,
        "methods": (
            "save",
            "saveAsTable",
            "insertInto",
            "csv",
            "json",
            "parquet",
            "orc",
            "text",
            "xml",
            "excel",
            "jdbc",
        ),
        "operation_prefix": "write.",
        "session_source": "_df",
    },
    "DataFrameWriterV2": {
        "implementation": auto_mod._DATAFRAME_WRITER_V2_ACTIONS,
        "methods": (
            "create",
            "replace",
            "createOrReplace",
            "append",
            "overwrite",
            "overwritePartitions",
        ),
        "operation_prefix": "write.",
        "session_source": "_df",
    },
}


def _auto_patch_surface_cases():
    for surface_name, spec in _AUTO_PATCH_SURFACE.items():
        for method_name in spec["methods"]:
            yield pytest.param(surface_name, method_name, id=f"{surface_name}.{method_name}")


def _make_auto_patch_target_class(surface_name: str, methods: tuple[str, ...], session_source: str):
    def __init__(self, session):
        self.calls = []
        if session_source == "sparkSession":
            self.sparkSession = session
        elif session_source == "_df":
            self._df = SimpleNamespace(sparkSession=session)
        else:
            raise AssertionError(f"unknown session source {session_source!r}")

    namespace = {"__init__": __init__}

    for method_name in methods:

        def _action(self, *args, _method_name=method_name, **kwargs):
            self.calls.append((_method_name, args, kwargs))
            return f"{surface_name}.{_method_name}.result"

        namespace[method_name] = _action

    return type(f"Fake{surface_name}", (), namespace)


@pytest.fixture(autouse=True)
def reset_auto():
    auto_mod._state.reset()
    yield
    auto_mod._state.reset()


def _make_session_class(name: str):
    class _Session(FakeSparkSession):
        pass

    _Session.__name__ = name
    return _Session


class TestInstrument:
    def test_instrumentation_options_are_explicit(self):
        options = auto_mod._instrumentation_options(
            destination="main.otel",
            endpoint=None,
            service_name=None,
            create_spans=None,
            create_tables=True,
            validation="off",
            export_interval_millis=None,
            failure_log_dir=None,
            failure_min_level=None,
            config=None,
            signals=None,
            privacy=None,
            capture_sql_text=None,
            capture_paths=None,
            capture_plan_fingerprint=None,
            capture_plan_literal_fingerprint=None,
            sample_rate=None,
            max_spans_per_session=None,
            max_attribute_bytes=None,
        )

        assert options["destination"] == "main.otel"
        assert "spark_session" not in options

    def test_span_budget_not_consumed_when_span_filter_skips_span(self):
        spark = FakeSparkSession()
        auto_mod._state.create_spans = True
        auto_mod._state.sample_rate = 1.0
        auto_mod._state.max_spans_per_session = 1
        auto_mod._state.span_count = 0
        configure_instrumentation_hooks(span_filter=lambda *_args: False)

        try:
            assert auto_mod._call_with_context(spark, lambda: "ok", span_name="spark.sql") == "ok"
            assert auto_mod._state.span_count == 0
        finally:
            reset_instrumentation_hooks()

    def test_bounded_span_attrs_truncates_utf8_on_codepoint_boundary(self):
        auto_mod._state.max_attribute_bytes = 4

        assert auto_mod._bounded_span_attrs({"text": "abéz"}) == {"text": "abé"}

        auto_mod._state.max_attribute_bytes = 3
        assert auto_mod._bounded_span_attrs({"text": "abéz"}) == {"text": "ab"}

    def test_patches_sql(self):
        spark = FakeSparkSession()
        original = FakeSparkSession.sql
        auto_mod.instrument(spark)
        assert FakeSparkSession.sql is not original

    def test_idempotent(self):
        auto_mod.instrument(FakeSparkSession())
        patched_sql = FakeSparkSession.sql
        auto_mod.instrument(FakeSparkSession())
        assert auto_mod._state.instrumented
        assert FakeSparkSession.sql is patched_sql

    def test_uninstrument_restores(self):
        original = FakeSparkSession.sql
        auto_mod.instrument(FakeSparkSession())
        assert FakeSparkSession.sql is not original
        auto_mod.uninstrument()
        assert FakeSparkSession.sql is original

    def test_handle_close_uninstruments(self):
        original = FakeSparkSession.sql
        handle = auto_mod.instrument(FakeSparkSession())
        assert FakeSparkSession.sql is not original
        handle.close()
        assert handle.closed is True
        assert FakeSparkSession.sql is original

    def test_sql_still_works(self):
        spark = FakeSparkSession()
        auto_mod.instrument(spark)
        assert spark.sql("SELECT 1") == "result:SELECT 1"

    def test_no_tag_without_span_when_create_spans_false(self):
        spark = FakeSparkSession()
        spark._tags = set()
        auto_mod.instrument(spark, create_spans=False)
        spark.sql("SELECT 1")
        assert len(spark._tags) == 0

    def test_tag_injected_with_span(self, otel_env):
        spark = FakeSparkSession()
        spark._tags = set()
        auto_mod.instrument(spark, create_spans=False)
        tracer = trace.get_tracer("test")
        with tracer.start_as_current_span("parent"):
            spark.sql("SELECT 1")
        # Tag injected then cleared
        assert len(spark._tags) == 0

    def test_create_spans_mode(self, otel_env):
        spark = FakeSparkSession()
        auto_mod.instrument(spark, create_spans=True)
        spark.sql("SELECT 1")
        spans = otel_env.get_finished_spans()
        assert any(s.name == "spark.sql" for s in spans)

    def test_create_spans_captures_query(self, otel_env):
        # Refresh the tracer to use the current (test) provider
        auto_mod._state.tracer = trace.get_tracer("pyspark.otel.auto", __version__)
        spark = FakeSparkSession()
        auto_mod.instrument(spark, create_spans=True)
        spark.sql("SELECT * FROM big_table WHERE id > 100")
        spans = otel_env.get_finished_spans()
        sql_span = next(s for s in spans if s.name == "spark.sql")
        assert sql_span.kind == SpanKind.CLIENT
        assert sql_span.instrumentation_scope.version == "0.1.0"
        assert "big_table" in sql_span.attributes.get("db.query.text", "")
        assert "spark.operation" not in sql_span.attributes

    def test_sql_records_operation_metric_when_metrics_export_is_enabled(self, monkeypatch):
        spark = FakeSparkSession()
        metric_calls = []
        counter = SimpleNamespace(add=lambda value, attrs: metric_calls.append((value, attrs)))
        monkeypatch.setattr(auto_mod, "_get_operation_counter", lambda: counter)
        monkeypatch.setattr(auto_mod, "_configure_providers", lambda *args, **kwargs: None)
        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)

        auto_mod.instrument(
            spark,
            config=auto_mod.OtelConfig(
                endpoint="https://collector.example.com/otel",
                tables=auto_mod.DatabricksTables(metrics="obs.metrics"),
            ),
            create_spans=False,
        )
        spark.sql("SELECT 1")

        assert metric_calls == [
            (
                1,
                {
                    "spark.operation": "sql",
                    "spark.operation.status": "ok",
                },
            )
        ]

    def test_create_spans_omits_query_when_policy_disables_sql_text(self, otel_env, monkeypatch):
        monkeypatch.setenv("PYSPARK_OTEL_TELEMETRY_CAPTURE_SQL_TEXT", "false")
        auto_mod._state.tracer = trace.get_tracer("pyspark.otel.auto", __version__)
        spark = FakeSparkSession()
        auto_mod.instrument(spark, create_spans=True)
        spark.sql("SELECT * FROM secret_table")
        spans = otel_env.get_finished_spans()
        sql_span = next(s for s in spans if s.name == "spark.sql")
        assert "db.query.text" not in sql_span.attributes
        assert "spark.operation" not in sql_span.attributes

    def test_create_spans_redacts_query_with_secret_assignment(self, otel_env):
        auto_mod._state.tracer = trace.get_tracer("pyspark.otel.auto", __version__)
        spark = FakeSparkSession()
        auto_mod.instrument(spark, create_spans=True)
        spark.sql("SET spark.hadoop.fs.azure.account.key.storage = super-secret")
        spans = otel_env.get_finished_spans()
        sql_span = next(s for s in spans if s.name == "spark.sql")
        assert "super-secret" not in sql_span.attributes["db.query.text"]
        assert "[REDACTED]" in sql_span.attributes["db.query.text"]
        assert "super-secret" not in sql_span.attributes["db.query.text"]

    def test_sample_rate_zero_suppresses_driver_action_spans(self, otel_env):
        auto_mod._state.tracer = trace.get_tracer("pyspark.otel.auto", __version__)
        spark = FakeSparkSession()
        auto_mod.instrument(spark, create_spans=True, sample_rate=0.0)

        spark.sql("SELECT 1")

        assert [span.name for span in otel_env.get_finished_spans()] == []

    def test_max_spans_per_session_caps_driver_action_spans(self, otel_env):
        auto_mod._state.tracer = trace.get_tracer("pyspark.otel.auto", __version__)
        spark = FakeSparkSession()
        auto_mod.instrument(spark, create_spans=True, max_spans_per_session=1)

        spark.sql("SELECT 1")
        spark.sql("SELECT 2")

        assert [span.name for span in otel_env.get_finished_spans()].count("spark.sql") == 1

    def test_max_attribute_bytes_truncates_string_span_attributes(self, otel_env):
        auto_mod._state.tracer = trace.get_tracer("pyspark.otel.auto", __version__)
        spark = FakeSparkSession()
        auto_mod.instrument(spark, create_spans=True, max_attribute_bytes=10)

        spark.sql("SELECT * FROM very_large_table")

        sql_span = next(span for span in otel_env.get_finished_spans() if span.name == "spark.sql")
        assert sql_span.attributes["db.query.text"] == "SELECT * F"

    def test_classic_create_spans_configures_providers(self, monkeypatch):
        spark = FakeSparkSession()
        calls = []

        def fake_configure_providers(session, config, *, signals=None, **_kwargs):
            calls.append(("providers", config, signals))

        monkeypatch.setattr(auto_mod, "_configure_providers", fake_configure_providers)
        auto_mod.instrument(spark, create_spans=True)

        assert len(calls) == 1
        assert calls[0][1].service_name == "spark"
        assert calls[0][2] == ("traces",)

    def test_console_only_mode_uses_console_providers_and_defaults_to_all_signals(self, monkeypatch):
        spark = FakeSparkSession({"spark.databricks.workspaceUrl": "https://workspace.example.com"})
        provider_calls = []
        validation_calls = []
        monkeypatch.setattr(
            auto_mod,
            "_configure_providers",
            lambda session, config, **kwargs: provider_calls.append(
                (session, config, kwargs)
            ),
        )
        monkeypatch.setattr(
            auto_mod.OtelHandle,
            "_auto_validate",
            lambda self, raise_on_error=False: validation_calls.append(raise_on_error),
        )

        handle = auto_mod.instrument(
            spark,
            console=True,
            validation="raise",
            export_interval_millis=250,
        )

        assert len(provider_calls) == 1
        assert provider_calls[0][0] is spark
        assert provider_calls[0][1].endpoint == ""
        assert provider_calls[0][1].tables.as_dict() == {"traces": "", "logs": "", "metrics": ""}
        assert provider_calls[0][2]["signals"] == ("traces", "metrics", "logs")
        assert provider_calls[0][2]["export_interval_millis"] == 250
        assert provider_calls[0][2]["console"] is True
        assert handle.config.endpoint == ""
        assert validation_calls == []
        assert auto_mod._state.console is True

    def test_explain_config_reports_console_only_mode(self):
        spark = FakeSparkSession({"spark.databricks.workspaceUrl": "https://workspace.example.com"})

        plan = auto_mod.explain_config(
            spark,
            console=True,
            validation="raise",
        )

        assert plan.console is True
        assert plan.exporter == "console"
        assert plan.endpoint == ""
        assert plan.tables == {}
        assert plan.signals == ("traces", "metrics", "logs")
        assert plan.create_tables is False
        assert plan.validation_probe is False
        assert plan.failure_log_routing.normal == "console"
        assert plan.as_dict()["exporter"] == "console"
        assert plan.as_dict()["console"] is True

    def test_console_mode_can_fan_out_with_otlp_destination(self):
        spark = FakeSparkSession({"spark.databricks.workspaceUrl": "https://workspace.example.com"})

        plan = auto_mod.explain_config(
            spark,
            destination="main.otel",
            console=True,
            validation="raise",
        )

        assert plan.console is True
        assert plan.exporter == "otlp+console"
        assert plan.endpoint == "https://workspace.example.com/api/2.0/otel"
        assert plan.tables == {
            "traces": "main.otel.otel_spans",
            "logs": "main.otel.otel_logs",
            "metrics": "main.otel.otel_metrics",
        }
        assert plan.signals == ("traces", "metrics", "logs")
        assert plan.create_tables is True
        assert plan.validation_probe is True

    def test_console_mode_span_exporter_writes_stdout(self, capsys):
        spark = FakeSparkSession()

        auto_mod.instrument(spark, console=True, signals=("traces",), create_spans=True)
        spark.sql("SELECT 1")

        output = capsys.readouterr().out
        assert '"name":"spark.sql"' in output
        assert '"db.query.text":"SELECT 1"' in output

    def test_export_interval_option_is_forwarded_to_metric_export(self, monkeypatch):
        spark = FakeSparkSession()
        captured = {}

        def fake_configure_providers(session, config, *, signals=None, export_interval_millis=None):
            captured["session"] = session
            captured["config"] = config
            captured["signals"] = signals
            captured["export_interval_millis"] = export_interval_millis

        monkeypatch.setattr(auto_mod, "_configure_providers", fake_configure_providers)
        auto_mod.instrument(spark, export_interval_millis=250)

        assert captured["session"] is spark
        assert captured["signals"] == ("traces",)
        assert captured["export_interval_millis"] == 250

    def test_reinstrument_reconfigures_when_export_interval_changes(self, monkeypatch):
        spark = FakeSparkSession()
        intervals = []

        def fake_configure_providers(session, config, *, signals=None, export_interval_millis=None):
            intervals.append(export_interval_millis)

        monkeypatch.setattr(auto_mod, "_configure_providers", fake_configure_providers)
        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)

        auto_mod.instrument(spark, export_interval_millis=250)
        auto_mod.instrument(spark, export_interval_millis=500)

        assert intervals == [250, 500]

    def test_validation_failure_rolls_back_partial_instrumentation(self, monkeypatch):
        spark = FakeSparkSession()
        original_sql = type(spark).sql
        monkeypatch.setattr(auto_mod, "_configure_providers", lambda *args, **kwargs: None)
        monkeypatch.setattr(
            auto_mod.OtelHandle,
            "_auto_validate",
            lambda self, raise_on_error=False: (_ for _ in ()).throw(RuntimeError("bad validation")),
        )

        with pytest.raises(RuntimeError, match="bad validation"):
            auto_mod.instrument(spark, validation="raise")

        assert auto_mod._state.instrumented is False
        assert type(spark).sql is original_sql

    def test_auto_validation_holds_state_lock_against_concurrent_uninstrument(self):
        spark = FakeSparkSession()
        entered = threading.Event()
        release = threading.Event()

        def validate(_self, raise_on_error=False):
            entered.set()
            assert release.wait(timeout=2)

        handle = auto_mod.OtelHandle(spark, auto_mod.OtelConfig(), name="test")
        handle._auto_validate = validate.__get__(handle, auto_mod.OtelHandle)
        auto_mod._state.instrumented = True
        auto_mod._state.session_id = id(spark)

        validate_thread = threading.Thread(
            target=lambda: auto_mod._validate_or_rollback(
                handle,
                spark,
                validation_probe=True,
                raise_on_error=False,
            )
        )
        validate_thread.start()
        assert entered.wait(timeout=2)

        uninstrument_thread = threading.Thread(target=lambda: auto_mod.uninstrument(spark))
        uninstrument_thread.start()
        time.sleep(0.05)
        assert uninstrument_thread.is_alive()

        release.set()
        validate_thread.join(timeout=2)
        uninstrument_thread.join(timeout=2)

        assert not validate_thread.is_alive()
        assert not uninstrument_thread.is_alive()

    def test_uninstrument_tears_down_providers_outside_state_lock(self, monkeypatch):
        observed = []

        def teardown():
            acquired = auto_mod._state.lock.acquire(blocking=False)
            if acquired:
                auto_mod._state.lock.release()
            observed.append(acquired)

        monkeypatch.setattr(auto_mod, "_teardown_providers", teardown)

        auto_mod.uninstrument(FakeSparkSession())

        assert observed == [True]

    def test_budgeted_span_reads_sample_rate_under_state_lock(self, monkeypatch):
        observed = []
        auto_mod._state.sample_rate = 0.5
        auto_mod._state.max_spans_per_session = None

        def random_probe():
            acquired = auto_mod._state.lock.acquire(blocking=False)
            if acquired:
                auto_mod._state.lock.release()
            observed.append(acquired)
            return 0.0

        monkeypatch.setattr(auto_mod.random, "random", random_probe)

        assert auto_mod._should_create_budgeted_span() is True
        assert observed == [False]

    def test_reinstrument_provider_failure_restores_previous_provider_config(self, monkeypatch):
        spark = FakeSparkSession()
        active = {}
        calls = []

        def fake_configure_providers(_spark, config, **_kwargs):
            calls.append(config.endpoint)
            active["endpoint"] = config.endpoint
            if config.endpoint == "https://new.example.com/otel":
                raise RuntimeError("provider setup failed")

        monkeypatch.setattr(auto_mod, "_configure_providers", fake_configure_providers)
        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)

        old_config = auto_mod.OtelConfig(endpoint="https://old.example.com/otel")
        new_config = auto_mod.OtelConfig(endpoint="https://new.example.com/otel")
        auto_mod.instrument(spark, config=old_config)

        with pytest.raises(RuntimeError, match="provider setup failed"):
            auto_mod.instrument(spark, config=new_config)

        assert calls == [
            "https://old.example.com/otel",
            "https://new.example.com/otel",
            "https://old.example.com/otel",
        ]
        assert active["endpoint"] == "https://old.example.com/otel"
        assert auto_mod._state.config == old_config

    def test_explain_config_resolves_plan_without_side_effects(self, monkeypatch):
        spark = FakeSparkSession({"spark.databricks.workspaceUrl": "https://workspace.example.com"})
        configure_providers = MagicMock()
        auto_validate = MagicMock()
        monkeypatch.setattr(auto_mod, "_configure_providers", configure_providers)
        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", auto_validate)

        plan = auto_mod.explain_config(
            spark,
            destination="main.otel",
            signals=("traces", "metrics"),
        )

        assert isinstance(plan, auto_mod.InstrumentationPlan)
        assert plan.endpoint == "https://workspace.example.com/api/2.0/otel"
        assert plan.tables == {
            "traces": "main.otel.otel_spans",
            "metrics": "main.otel.otel_metrics",
        }
        assert plan.signals == ("traces", "metrics")
        assert plan.validation_probe is False
        assert plan.runtime_surface == "spark"
        assert plan.failure_log_routing.enabled is False
        assert not auto_mod._state.instrumented
        configure_providers.assert_not_called()
        auto_validate.assert_not_called()

    def test_explain_config_includes_driver_span_budget(self, monkeypatch):
        spark = FakeSparkSession({"spark.databricks.workspaceUrl": "https://workspace.example.com"})
        monkeypatch.setattr(auto_mod, "_configure_providers", MagicMock())

        plan = auto_mod.explain_config(
            spark,
            destination="main.otel",
            sample_rate=0.25,
            max_spans_per_session=10,
            max_attribute_bytes=1024,
        )

        assert plan.sample_rate == 0.25
        assert plan.max_spans_per_session == 10
        assert plan.max_attribute_bytes == 1024
        assert plan.as_dict()["sample_rate"] == 0.25

    @pytest.mark.parametrize(
        ("option", "value", "message"),
        [
            ("sample_rate", 2.0, "sample_rate must be between"),
            ("sample_rate", -0.1, "sample_rate must be between"),
            ("max_spans_per_session", -1, "max_spans_per_session must be"),
            ("max_attribute_bytes", -1, "max_attribute_bytes must be"),
        ],
    )
    def test_invalid_driver_span_budget_is_rejected(self, option, value, message):
        with pytest.raises(ValueError, match=message):
            auto_mod.instrument(FakeSparkSession(), **{option: value})

    def test_validation_probe_is_controlled_by_single_mode(self, monkeypatch):
        validation_modes = []
        monkeypatch.setattr(auto_mod, "_configure_providers", lambda *a, **kw: None)
        monkeypatch.setattr(
            auto_mod.OtelHandle,
            "_auto_validate",
            lambda self, raise_on_error=False: validation_modes.append(raise_on_error),
        )

        spark = FakeSparkSession()
        auto_mod.instrument(spark)
        assert validation_modes == []

        auto_mod.uninstrument()
        auto_mod.instrument(FakeSparkSession(), validation="warn")
        assert validation_modes == [False]

        auto_mod.uninstrument()
        auto_mod.instrument(FakeSparkSession(), validation="raise")
        assert validation_modes == [False, True]

    @pytest.mark.parametrize("validation", [True, False, "true", "strict"])
    def test_validation_rejects_non_string_and_legacy_modes(self, validation):
        with pytest.raises((TypeError, ValueError), match="validation must be one of"):
            auto_mod.instrument(FakeSparkSession(), validation=validation)

    def test_validation_none_is_off(self, monkeypatch):
        validation_modes = []
        monkeypatch.setattr(auto_mod, "_configure_providers", lambda *a, **kw: None)
        monkeypatch.setattr(
            auto_mod.OtelHandle,
            "_auto_validate",
            lambda self, raise_on_error=False: validation_modes.append(raise_on_error),
        )

        auto_mod.instrument(FakeSparkSession(), validation=None)

        assert validation_modes == []

    def test_classic_jvm_listener_defaults_to_propagation_only(self, monkeypatch):
        class ListenerSparkSession(FakeSparkSession):
            def __init__(self):
                super().__init__()
                self.conf = MagicMock()
                values = {
                    "spark.extraListeners": (
                        "com.databricks.backend.daemon.driver.DBCEventLoggingListener,"
                        "com.databrickslabs.otel.spark.OtelSparkListener"
                    ),
                }
                self.conf.get.side_effect = lambda key: values[key]

        monkeypatch.setattr(auto_mod, "_configure_providers", lambda *a, **kw: None)

        auto_mod.instrument(ListenerSparkSession())

        assert auto_mod._state.create_spans is False

    def test_privacy_kwargs_override_runtime_policy(self, otel_env, monkeypatch):
        monkeypatch.setenv("PYSPARK_OTEL_TELEMETRY_CAPTURE_SQL_TEXT", "true")
        auto_mod._state.tracer = trace.get_tracer("pyspark.otel.auto", __version__)
        spark = FakeSparkSession()
        auto_mod.instrument(spark, create_spans=True, capture_sql_text=False)
        spark.sql("SELECT * FROM private_table")

        sql_span = next(s for s in otel_env.get_finished_spans() if s.name == "spark.sql")
        assert "db.query.text" not in sql_span.attributes

    def test_privacy_safe_disables_sql_text_and_paths(self, monkeypatch):
        spark = FakeSparkSession()

        plan = auto_mod.explain_config(spark, privacy="safe")

        assert plan.privacy == "safe"
        assert plan.capture_sql_text is False
        assert plan.capture_paths is False

    def test_explain_config_reports_failure_log_routing(self, tmp_path):
        spark = FakeSparkSession()

        plan = auto_mod.explain_config(
            spark,
            endpoint="https://collector.example.com/otel",
            config=auto_mod.OtelConfig(
                endpoint="https://collector.example.com/otel",
                tables=auto_mod.DatabricksTables(logs="main.otel.otel_logs"),
            ),
            signals=("logs",),
            failure_log_dir=str(tmp_path),
            failure_min_level="ERROR",
        )

        assert plan.failure_log_routing.enabled is True
        assert plan.failure_log_routing.normal == "batch_otlp_below_failure"
        assert plan.failure_log_routing.failure == ("sync_otlp", "volume")
        assert plan.failure_log_routing.failure_log_dir == str(tmp_path)
        assert plan.failure_log_routing.failure_min_level == "ERROR"
        assert plan.as_dict()["failure_log_routing"] == {
            "enabled": True,
            "normal": "batch_otlp_below_failure",
            "failure": ("sync_otlp", "volume"),
            "failure_log_dir": str(tmp_path),
            "failure_min_level": "ERROR",
        }

    def test_configure_providers_reuses_one_resource_for_enabled_signals(self, monkeypatch):
        spark = FakeSparkSession()
        resource = object()
        calls = []

        monkeypatch.setattr(
            "pyspark_otel._resource_build.build_resource",
            lambda spark_session, service_name: calls.append(("resource", spark_session, service_name)) or resource,
        )

        def fake_import(module_name):
            function_name = {
                "pyspark_otel.trace_export": "_configure_trace_export",
                "pyspark_otel.log_export": "_configure_log_export",
                "pyspark_otel.metric_export": "_configure_metric_export",
            }[module_name]

            def configure(session, *, config, resource):
                calls.append((module_name, session, config, resource))

            return SimpleNamespace(**{function_name: configure})

        monkeypatch.setattr(auto_mod.importlib, "import_module", fake_import)
        config = auto_mod.OtelConfig(
            endpoint="https://collector.example.com/otel",
            service_name="shared-svc",
            tables=auto_mod.DatabricksTables(
                traces="obs.traces",
                logs="obs.logs",
                metrics="obs.metrics",
            ),
        )

        auto_mod._configure_providers(spark, config)

        assert calls == [
            ("resource", spark, "shared-svc"),
            ("pyspark_otel.trace_export", spark, config, resource),
            ("pyspark_otel.log_export", spark, config, resource),
            ("pyspark_otel.metric_export", spark, config, resource),
        ]

    def test_configure_providers_passes_failure_logging_options_only_to_log_export(self, monkeypatch, tmp_path):
        spark = FakeSparkSession()
        resource = object()
        calls = []

        monkeypatch.setattr(
            "pyspark_otel._resource_build.build_resource",
            lambda spark_session, service_name: resource,
        )

        def fake_import(module_name):
            function_name = {
                "pyspark_otel.trace_export": "_configure_trace_export",
                "pyspark_otel.log_export": "_configure_log_export",
                "pyspark_otel.metric_export": "_configure_metric_export",
            }[module_name]

            def configure(session, **kwargs):
                calls.append((module_name, session, kwargs))

            return SimpleNamespace(**{function_name: configure})

        monkeypatch.setattr(auto_mod.importlib, "import_module", fake_import)
        config = auto_mod.OtelConfig(
            endpoint="https://collector.example.com/otel",
            tables=auto_mod.DatabricksTables(
                traces="obs.traces",
                logs="obs.logs",
                metrics="obs.metrics",
            ),
        )

        auto_mod._configure_providers(
            spark,
            config,
            log_export_options={
                "failure_log_dir": str(tmp_path),
                "failure_min_level": "ERROR",
            },
        )

        trace_kwargs = calls[0][2]
        log_kwargs = calls[1][2]
        metric_kwargs = calls[2][2]
        assert "failure_log_dir" not in trace_kwargs
        assert log_kwargs["failure_log_dir"] == str(tmp_path)
        assert log_kwargs["failure_min_level"] == "ERROR"
        assert "failure_log_dir" not in metric_kwargs

    def test_configure_providers_raises_on_provider_failure_when_validation_raises(self, monkeypatch):
        spark = FakeSparkSession()
        monkeypatch.setattr("pyspark_otel._resource_build.build_resource", lambda *_args, **_kwargs: object())

        def fake_import(_module_name):
            def configure(*_args, **_kwargs):
                raise RuntimeError("exporter setup failed")

            return SimpleNamespace(_configure_trace_export=configure)

        monkeypatch.setattr(auto_mod.importlib, "import_module", fake_import)
        config = auto_mod.OtelConfig(endpoint="https://collector.example.com/otel")

        with pytest.raises(RuntimeError, match="exporter setup failed"):
            auto_mod._configure_providers(spark, config, raise_on_error=True)

    def test_configure_providers_logs_provider_failure_by_default(self, monkeypatch, caplog):
        spark = FakeSparkSession()
        monkeypatch.setattr("pyspark_otel._resource_build.build_resource", lambda *_args, **_kwargs: object())

        def fake_import(_module_name):
            def configure(*_args, **_kwargs):
                raise RuntimeError("exporter setup failed")

            return SimpleNamespace(_configure_trace_export=configure)

        monkeypatch.setattr(auto_mod.importlib, "import_module", fake_import)

        with caplog.at_level("DEBUG", logger="pyspark.otel"):
            auto_mod._configure_providers(spark, auto_mod.OtelConfig(endpoint="https://collector.example.com/otel"))

        assert "Could not configure trace export: exporter setup failed" in caplog.text

    def test_missing_log_level_conf_preserves_env_fallback(self, monkeypatch):
        levels = []
        monkeypatch.setattr("pyspark_otel.logging_config.configure_logging", lambda level=None: levels.append(level))
        monkeypatch.setattr(auto_mod, "_configure_providers", lambda *args, **kwargs: None)
        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda *args, **kwargs: None)

        auto_mod.instrument(FakeSparkSession(), create_spans=False)

        assert levels == [None]

    def test_validation_raise_controls_auto_validation(self, monkeypatch):
        validation_modes = []
        monkeypatch.setattr(auto_mod, "_configure_providers", lambda *a, **kw: None)
        monkeypatch.setattr(
            auto_mod.OtelHandle,
            "_auto_validate",
            lambda self, raise_on_error=False: validation_modes.append(raise_on_error),
        )

        spark = FakeSparkSession()
        auto_mod.instrument(
            spark,
            endpoint="https://collector.example.com/api/2.0/otel",
            validation="raise",
        )

        assert validation_modes == [True]

    def test_classic_create_spans_uses_trace_only_when_jvm_listener_present(self, monkeypatch):
        class ListenerSparkSession(FakeSparkSession):
            def __init__(self):
                super().__init__()
                self.conf = MagicMock()
                values = {
                    "spark.extraListeners": (
                        "com.databricks.backend.daemon.driver.DBCEventLoggingListener,"
                        "com.databrickslabs.otel.spark.OtelSparkListener"
                    ),
                }
                self.conf.get.side_effect = lambda key: values[key]

        spark = ListenerSparkSession()
        calls = []
        cfg = auto_mod.OtelConfig(
            service_name="spark",
            tables=auto_mod.DatabricksTables(
                traces="obs.traces",
                logs="obs.logs",
                metrics="obs.metrics",
            ),
        )

        def fake_configure_providers(session, config, *, signals=None, **_kwargs):
            calls.append((config, signals))

        monkeypatch.setattr(auto_mod, "_configure_providers", fake_configure_providers)
        auto_mod.instrument(spark, config=cfg, create_spans=True)

        assert len(calls) == 1
        assert calls[0][0].tables.traces == "obs.traces"
        assert calls[0][0].tables.logs == ""
        assert calls[0][0].tables.metrics == ""
        assert calls[0][1] == ("traces",)

    def test_connect_uses_trace_only_providers_when_jvm_listener_present(self, monkeypatch):
        class ConnectSparkSession:
            def __init__(self):
                self._tags = set()
                self.client = SimpleNamespace(_channel=object())
                self.conf = MagicMock()
                values = {
                    "spark.extraListeners": (
                        "com.databricks.backend.daemon.driver.DBCEventLoggingListener,"
                        "com.databrickslabs.otel.spark.OtelSparkListener"
                    ),
                }
                self.conf.get.side_effect = lambda key: values[key]

            def sql(self, query, *args, **kwargs):
                return f"result:{query}"

            def addTag(self, tag):
                self._tags.add(tag)

            def removeTag(self, tag):
                self._tags.discard(tag)

            def getTags(self):
                return list(self._tags)

        spark = ConnectSparkSession()
        cfg = auto_mod.OtelConfig(
            endpoint="https://workspace.example.com/api/2.0/otel",
            tables=auto_mod.DatabricksTables(
                traces="obs.traces",
                logs="obs.logs",
                metrics="obs.metrics",
            ),
        )
        provider_configs = []

        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)
        monkeypatch.setattr("pyspark_otel.connect.instrument_connect", lambda *a, **kw: None)

        def fake_configure_providers(session, config, *, signals=None, **_kwargs):
            provider_configs.append((config, signals))

        monkeypatch.setattr(auto_mod, "_configure_providers", fake_configure_providers)
        auto_mod.instrument(spark, config=cfg, create_spans=True)

        assert len(provider_configs) == 1
        assert provider_configs[0][0].tables.traces == "obs.traces"
        assert provider_configs[0][0].tables.logs == ""
        assert provider_configs[0][0].tables.metrics == ""
        assert provider_configs[0][1] == ("traces",)

    def test_explicit_endpoint_service_and_tables_without_catalog_or_schema(self, monkeypatch):
        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)

        spark = FakeSparkSession()
        handle = auto_mod.instrument(
            spark,
            config=auto_mod.OtelConfig(
                endpoint="https://collector.example.com",
                service_name="search-app",
                tables=auto_mod.DatabricksTables(logs="obs.logs"),
            ),
            create_spans=False,
        )

        assert handle.config.endpoint == "https://collector.example.com"
        assert handle.config.service_name == "search-app"
        assert handle.config.tables.logs == "obs.logs"

    def test_reinstrument_patches_new_session_class(self, monkeypatch):
        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)

        session_v1 = _make_session_class("SessionV1")
        session_v2 = _make_session_class("SessionV2")

        spark_v1 = session_v1()
        spark_v2 = session_v2()
        original_v2_sql = session_v2.sql

        auto_mod.instrument(spark_v1, create_spans=False)
        auto_mod.instrument(spark_v2, create_spans=False)

        assert session_v2.sql is not original_v2_sql

    def test_reinstrument_clears_stale_tracer(self, monkeypatch):
        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)
        monkeypatch.setattr(auto_mod, "_configure_providers", lambda *a, **kw: None)

        class ConnectSparkSession:
            def __init__(self):
                self._tags = set()
                self.client = SimpleNamespace(_channel=object())

            def sql(self, query, *args, **kwargs):
                return f"result:{query}"

            def addTag(self, tag):
                self._tags.add(tag)

            def removeTag(self, tag):
                self._tags.discard(tag)

            def getTags(self):
                return list(self._tags)

        spark = ConnectSparkSession()
        old_config = auto_mod.OtelConfig(endpoint="https://old.example.com")
        new_config = auto_mod.OtelConfig(endpoint="https://new.example.com")

        monkeypatch.setattr("pyspark_otel.connect.instrument_connect", lambda *args, **kwargs: None)
        monkeypatch.setattr("pyspark_otel.connect.reinstall_interceptor", lambda *args, **kwargs: None)

        auto_mod.instrument(spark, config=old_config, create_spans=False)
        auto_mod._state.tracer = object()

        auto_mod.instrument(spark, config=new_config, create_spans=True)

        assert auto_mod._state.tracer is None

    def test_reinstrument_provider_failure_restores_previous_state(self, monkeypatch):
        monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)
        calls = []

        def configure_providers(_session, config, **_kwargs):
            calls.append(config.endpoint)
            if config.endpoint == "https://new.example.com":
                raise RuntimeError("new provider failed")

        monkeypatch.setattr(auto_mod, "_configure_providers", configure_providers)

        spark = FakeSparkSession()
        old_config = auto_mod.OtelConfig(endpoint="https://old.example.com")
        new_config = auto_mod.OtelConfig(endpoint="https://new.example.com")

        auto_mod.instrument(spark, config=old_config, create_spans=False, signals="traces")
        old_tracer = object()
        auto_mod._state.tracer = old_tracer
        old_policy = auto_mod._state.telemetry_policy
        old_plan_policy = auto_mod._state.plan_fingerprint_policy

        with pytest.raises(RuntimeError, match="new provider failed"):
            auto_mod.instrument(spark, config=new_config, create_spans=True, signals=("traces", "logs"))

        assert calls == ["https://old.example.com", "https://new.example.com", "https://old.example.com"]
        assert auto_mod._state.config == old_config
        assert auto_mod._state.create_spans is False
        assert auto_mod._state.enabled_signals == ("traces",)
        assert auto_mod._state.tracer is None
        assert auto_mod._state.telemetry_policy is old_policy
        assert auto_mod._state.plan_fingerprint_policy is old_plan_policy

    def test_get_tracer_prefers_local_provider_when_global_user_owned(self, monkeypatch):
        global_provider = MagicMock()
        local_provider = MagicMock()
        local_tracer = object()
        local_provider.get_tracer.return_value = local_tracer

        monkeypatch.setattr("pyspark_otel.trace_export._current_tracer_provider", lambda: local_provider)
        monkeypatch.setattr("pyspark_otel.auto.trace.get_tracer_provider", lambda: global_provider)

        assert auto_mod._get_tracer() is local_tracer
        local_provider.get_tracer.assert_called_once_with(
            "pyspark.otel.auto",
            __version__,
            schema_url=TELEMETRY_SCHEMA_URL,
        )
        global_provider.get_tracer.assert_not_called()

    def test_get_tracer_uses_global_provider_without_local_provider(self, monkeypatch):
        global_tracer = object()
        global_provider = MagicMock()
        global_provider.get_tracer.return_value = global_tracer

        monkeypatch.setattr("pyspark_otel.trace_export._current_tracer_provider", lambda: None)
        monkeypatch.setattr("pyspark_otel.auto.trace.get_tracer_provider", lambda: global_provider)

        assert auto_mod._get_tracer() is global_tracer
        global_provider.get_tracer.assert_called_once_with(
            "pyspark.otel.auto",
            __version__,
            schema_url=TELEMETRY_SCHEMA_URL,
        )


class TestAutoPatchSurface:
    def test_patch_surface_manifest_matches_implementation(self):
        assert {
            surface_name: spec["implementation"]
            for surface_name, spec in _AUTO_PATCH_SURFACE.items()
        } == {
            surface_name: spec["methods"]
            for surface_name, spec in _AUTO_PATCH_SURFACE.items()
        }

    @pytest.mark.parametrize(("surface_name", "method_name"), list(_auto_patch_surface_cases()))
    def test_each_dataframe_writer_action_is_wrapped_with_expected_operation(
        self,
        monkeypatch,
        surface_name,
        method_name,
    ):
        spark = FakeSparkSession()
        observed_calls = []
        target_classes = {
            name: _make_auto_patch_target_class(
                name,
                spec["methods"],
                spec["session_source"],
            )
            for name, spec in _AUTO_PATCH_SURFACE.items()
        }

        def fake_candidate_pyspark_classes(*targets):
            class_names = {class_name for _module_name, class_name in targets}
            assert len(class_names) == 1
            return [target_classes[next(iter(class_names))]]

        def fake_plan_attrs(target, session, hook_context=None):
            assert session is spark
            assert hook_context is None
            return {"test.surface": target.__class__.__name__}

        def fake_call_with_context(
            session,
            fn,
            span_name=None,
            span_attrs=None,
            span_kind=None,
            result_hook=None,
            metric_operation=None,
        ):
            observed_calls.append(
                {
                    "session": session,
                    "span_name": span_name,
                    "span_attrs": span_attrs,
                    "span_kind": span_kind,
                    "result_hook": result_hook,
                    "metric_operation": metric_operation,
                }
            )
            return fn()

        monkeypatch.setattr(auto_mod, "_candidate_pyspark_classes", fake_candidate_pyspark_classes)
        monkeypatch.setattr(auto_mod, "_plan_attrs", fake_plan_attrs)
        monkeypatch.setattr(auto_mod, "_call_with_context", fake_call_with_context)

        auto_mod._patch_dataframe_actions()

        target = target_classes[surface_name](spark)
        result = getattr(target, method_name)("arg", option=True)
        expected_operation = f"{_AUTO_PATCH_SURFACE[surface_name]['operation_prefix']}{method_name}"

        assert result == f"{surface_name}.{method_name}.result"
        assert target.calls == [(method_name, ("arg",), {"option": True})]
        assert observed_calls == [
            {
                "session": spark,
                "span_name": f"spark.{expected_operation}",
                "span_attrs": {"test.surface": f"Fake{surface_name}"},
                "span_kind": SpanKind.CLIENT,
                "result_hook": None,
                "metric_operation": expected_operation,
            }
        ]


class TestIsConnectSession:
    def test_classic(self):
        assert not auto_mod._is_connect_session(FakeSparkSession())

    def test_connect(self):
        spark = MagicMock()
        spark.client._channel = MagicMock()
        assert auto_mod._is_connect_session(spark)


class TestGetSession:
    def test_from_session(self):
        s = FakeSparkSession()
        assert auto_mod._get_session(s) is s

    def test_from_dataframe(self):
        s = FakeSparkSession()
        df = MagicMock()
        df.sparkSession = s
        assert auto_mod._get_session(df) is s

    def test_from_writer(self):
        s = FakeSparkSession()
        df = MagicMock()
        df.sparkSession = s
        writer = MagicMock()
        writer.sparkSession = None
        writer._df = df
        assert auto_mod._get_session(writer) is s
