"""Tests for optional Delta Lake Python API instrumentation."""

from __future__ import annotations

import sys
from types import ModuleType
from unittest.mock import MagicMock

import pytest
from opentelemetry import trace
from opentelemetry.trace import SpanKind

import pyspark_otel.auto as auto_mod
import pyspark_otel.delta as delta_mod
from tests.fakes import FakeTaggedSparkSession as FakeSparkSession


@pytest.fixture(autouse=True)
def reset_instrumentation():
    delta_mod._state.reset()
    auto_mod._state.reset()
    yield
    delta_mod._state.reset()
    auto_mod._state.reset()


@pytest.fixture
def fake_delta_tables(monkeypatch):
    tables_mod = ModuleType("delta.tables")

    class DeltaMergeBuilder:
        def __init__(self, spark):
            self._spark = spark

        def execute(self):
            self.tags_seen = set(self._spark.getTags())
            return "merged"

    class DeltaTableBuilder:
        def __init__(self, spark):
            self._spark = spark

        def execute(self):
            self.tags_seen = set(self._spark.getTags())
            return "created"

    class DeltaOptimizeBuilder:
        def __init__(self, spark):
            self._spark = spark

        def executeCompaction(self):
            self.tags_seen = set(self._spark.getTags())
            return "compacted"

        def executeZOrderBy(self, *cols):
            self.tags_seen = set(self._spark.getTags())
            self.cols = cols
            return "zordered"

    class DeltaTable:
        def __init__(self, spark):
            self._spark = spark
            self.tags_seen = set()

        def delete(self, condition=None):
            self.tags_seen = set(self._spark.getTags())
            return f"deleted:{condition}"

        def update(self, condition=None, set=None):
            self.tags_seen = set(self._spark.getTags())
            return "updated"

        def merge(self, source, condition):
            return DeltaMergeBuilder(self._spark)

        def optimize(self):
            return DeltaOptimizeBuilder(self._spark)

        @classmethod
        def forPath(cls, sparkSession, path, hadoopConf=None):
            table = cls(sparkSession)
            table.path = path
            return table

        @classmethod
        def create(cls, sparkSession=None):
            return DeltaTableBuilder(sparkSession)

    tables_mod.DeltaTable = DeltaTable
    tables_mod.DeltaMergeBuilder = DeltaMergeBuilder
    tables_mod.DeltaTableBuilder = DeltaTableBuilder
    tables_mod.DeltaOptimizeBuilder = DeltaOptimizeBuilder

    delta_pkg = ModuleType("delta")
    delta_pkg.tables = tables_mod
    monkeypatch.setitem(sys.modules, "delta", delta_pkg)
    monkeypatch.setitem(sys.modules, "delta.tables", tables_mod)
    return tables_mod


def test_instrument_delta_noops_when_delta_is_missing(monkeypatch):
    monkeypatch.delitem(sys.modules, "delta.tables", raising=False)
    monkeypatch.delitem(sys.modules, "delta", raising=False)
    original_import_module = delta_mod.importlib.import_module

    def import_module(name):
        if name == "delta.tables":
            raise ImportError(name)
        return original_import_module(name)

    monkeypatch.setattr(delta_mod.importlib, "import_module", import_module)

    assert delta_mod.instrument_delta() is False


def test_instrument_delta_patches_and_restores(fake_delta_tables):
    original = fake_delta_tables.DeltaTable.delete

    assert delta_mod.instrument_delta() is True
    assert fake_delta_tables.DeltaTable.delete is not original

    delta_mod.uninstrument_delta()

    assert fake_delta_tables.DeltaTable.delete is original


def test_delta_table_action_creates_span(fake_delta_tables, otel_env):
    spark = FakeSparkSession()

    delta_mod.instrument_delta(create_spans=True)
    table = fake_delta_tables.DeltaTable(spark)
    assert table.delete("id = 1") == "deleted:id = 1"

    spans = otel_env.get_finished_spans()
    delta_span = next(s for s in spans if s.name == "delta.delete")
    assert delta_span.kind == SpanKind.CLIENT
    assert delta_span.attributes["delta.operation"] == "delete"
    assert delta_span.attributes["delta.api.class"] == "DeltaTable"
    assert delta_span.attributes["delta.api.method"] == "delete"


def test_delta_action_propagates_parent_context_without_creating_span(fake_delta_tables, otel_env):
    spark = FakeSparkSession()
    table = fake_delta_tables.DeltaTable(spark)

    delta_mod.instrument_delta(create_spans=False)
    tracer = trace.get_tracer("test")
    with tracer.start_as_current_span("parent"):
        table.delete("id = 1")

    assert any(tag.startswith("traceparent:") for tag in table.tags_seen)
    assert spark._tags == set()
    assert [s.name for s in otel_env.get_finished_spans()] == ["parent"]


def test_delta_builder_execute_uses_factory_operation(fake_delta_tables, otel_env):
    spark = FakeSparkSession()

    delta_mod.instrument_delta(create_spans=True)
    fake_delta_tables.DeltaTable(spark).merge(source=object(), condition="target.id = source.id").execute()
    fake_delta_tables.DeltaTable.create(spark).execute()
    fake_delta_tables.DeltaTable(spark).optimize().executeCompaction()
    fake_delta_tables.DeltaTable(spark).optimize().executeZOrderBy("id")

    span_names = [s.name for s in otel_env.get_finished_spans()]
    assert "delta.merge" in span_names
    assert "delta.table.create" in span_names
    assert "delta.optimize.compaction" in span_names
    assert "delta.optimize.zorder" in span_names


def test_auto_instrument_enables_delta_when_available(fake_delta_tables, otel_env, monkeypatch):
    monkeypatch.setattr(auto_mod, "_configure_providers", lambda *args, **kwargs: None)
    monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)

    spark = FakeSparkSession()
    auto_mod.instrument(spark, create_spans=True)
    fake_delta_tables.DeltaTable(spark).delete()

    assert any(s.name == "delta.delete" for s in otel_env.get_finished_spans())


def test_auto_reinstrument_updates_delta_create_spans(fake_delta_tables, otel_env, monkeypatch):
    monkeypatch.setattr(auto_mod, "_configure_providers", lambda *args, **kwargs: None)
    monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)

    spark = FakeSparkSession()
    auto_mod.instrument(spark, create_spans=True)
    auto_mod.instrument(spark, create_spans=False)

    tracer = trace.get_tracer("test")
    with tracer.start_as_current_span("parent"):
        fake_delta_tables.DeltaTable(spark).delete()

    assert [s.name for s in otel_env.get_finished_spans()] == ["parent"]


def test_package_root_keeps_delta_instrumentation_in_submodule():
    import pyspark_otel

    assert "instrument_delta" not in dir(pyspark_otel)
    assert delta_mod.instrument_delta is not None


def test_delta_instrumentation_failures_do_not_break_auto(monkeypatch):
    spark = FakeSparkSession()
    monkeypatch.setattr(auto_mod, "_configure_providers", lambda *args, **kwargs: None)
    monkeypatch.setattr(auto_mod.OtelHandle, "_auto_validate", lambda self, raise_on_error=False: None)
    monkeypatch.setattr("pyspark_otel.delta.instrument_delta", MagicMock(side_effect=RuntimeError("boom")))

    handle = auto_mod.instrument(spark)

    assert handle.config.service_name == "spark"
