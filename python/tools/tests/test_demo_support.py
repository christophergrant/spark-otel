from __future__ import annotations

import json
import re
from datetime import datetime, timezone

import pytest
from pyspark_otel_tools import demo_support


class _Row(dict):
    def asDict(self, recursive=True):
        return dict(self)


class _FakeDataFrame:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return list(self._rows)


class _FakeSpark:
    def __init__(self, responses):
        self.responses = list(responses)
        self.sql_calls = []

    def sql(self, sql_text):
        self.sql_calls.append(sql_text)
        if not self.responses:
            raise AssertionError("unexpected SQL call")
        return _FakeDataFrame(self.responses.pop(0))


def test_split_uc_table_name_accepts_only_three_part_names():
    assert demo_support.split_uc_table_name(" cat . schema . table ") == ("cat", "schema", "table")

    with pytest.raises(ValueError, match="Expected catalog.schema.table"):
        demo_support.split_uc_table_name("cat.schema")


def test_sql_and_variant_escaping():
    assert demo_support.sql_string(r"owner's\path") == r"owner''s\\path"
    assert demo_support.variant_get("attrs", "a'b\"c\\d", "BIGINT") == (
        "variant_get(attrs, '$[\"a''b\\\"c\\\\d\"]', 'BIGINT')"
    )


def test_new_run_id_is_timestamp_with_short_suffix():
    assert re.match(r"^\d{8}_\d{6}_[0-9a-f]{6}$", demo_support.new_run_id())


def test_build_uc_config_validates_shared_catalog_schema():
    cfg = demo_support.build_uc_config(
        traces_table="main.obs.traces",
        logs_table="main.obs.logs",
        metrics_table="main.obs.metrics",
        service_name="demo-service",
    )

    assert cfg.service_name == "demo-service"
    assert cfg.tables.traces == "main.obs.traces"
    assert cfg.tables.logs == "main.obs.logs"
    assert cfg.tables.metrics == "main.obs.metrics"

    with pytest.raises(ValueError, match="At least one"):
        demo_support.build_uc_config(service_name="demo-service")

    with pytest.raises(ValueError, match="same catalog.schema"):
        demo_support.build_uc_config(
            traces_table="main.obs.traces",
            logs_table="other.obs.logs",
            service_name="demo-service",
        )


def test_fresh_filter_escapes_service_and_appends_extra_clauses():
    window_start = datetime(2026, 5, 3, 12, 34, 56, tzinfo=timezone.utc)

    filter_sql = demo_support.fresh_filter("svc'one", window_start, "severity_text = 'ERROR'")

    assert "date >= DATE '2026-05-03'" in filter_sql
    assert "time >= TIMESTAMP '2026-05-03 12:34:56'" in filter_sql
    assert "service_name = 'svc''one'" in filter_sql
    assert filter_sql.endswith("severity_text = 'ERROR'")


def test_poll_count_and_rows_return_after_minimum_rows(monkeypatch):
    sleep_calls = []
    monkeypatch.setattr(demo_support.time, "sleep", lambda seconds: sleep_calls.append(seconds))
    spark = _FakeSpark(
        [
            [{"row_count": 0}],
            [{"row_count": 3}],
            [_Row({"id": 1}), _Row({"id": 2})],
        ]
    )

    assert demo_support.poll_count(spark, "select count(*) row_count", label="logs", timeout_seconds=30) == 3
    assert demo_support.poll_rows(spark, "select * from logs", label="logs", timeout_seconds=30, min_rows=2) == [
        {"id": 1},
        {"id": 2},
    ]
    assert sleep_calls == [5]


def test_poll_rows_times_out_without_enough_rows(monkeypatch):
    now = iter([0, 1, 2, 3])
    monkeypatch.setattr(demo_support.time, "time", lambda: next(now))
    monkeypatch.setattr(demo_support.time, "sleep", lambda _seconds: None)
    spark = _FakeSpark([[], []])

    with pytest.raises(AssertionError, match="Timed out waiting for traces"):
        demo_support.poll_rows(spark, "select * from traces", label="traces", timeout_seconds=2, min_rows=1)


def test_poll_trace_bridge_rows_requires_root_python_and_jvm_spans(monkeypatch):
    monkeypatch.setattr(demo_support.time, "sleep", lambda _seconds: None)
    spark = _FakeSpark(
        [
            [_Row({"name": "demo.trace_bridge.root", "span_id": "root", "parent_span_id": "", "trace_id": "trace"})],
            [
                _Row({"name": "demo.trace_bridge.root", "span_id": "root", "parent_span_id": "", "trace_id": "trace"}),
                _Row({"name": "spark.sql", "span_id": "py", "parent_span_id": "root", "trace_id": "trace"}),
                _Row({"name": "sql.query 1", "span_id": "jvm", "parent_span_id": "other", "trace_id": "trace"}),
            ],
        ]
    )

    rows = demo_support.poll_trace_bridge_rows(
        spark,
        traces_table="main.obs.traces",
        trace_id="trace",
        root_span_id="root",
        timeout_seconds=30,
    )

    assert [row["name"] for row in rows] == ["demo.trace_bridge.root", "spark.sql", "sql.query 1"]
    assert "FROM main.obs.traces" in spark.sql_calls[0]
    assert "trace_id = 'trace'" in spark.sql_calls[0]


def test_task_value_and_notebook_exit_helpers():
    class _TaskValues:
        def __init__(self):
            self.calls = []

        def set(self, *, key, value):
            self.calls.append((key, value))

    class _Notebook:
        def __init__(self):
            self.exited_with = None

        def exit(self, value):
            self.exited_with = value

    class _Dbutils:
        def __init__(self):
            self.jobs = type("Jobs", (), {"taskValues": _TaskValues()})()
            self.notebook = _Notebook()

    dbutils = _Dbutils()

    demo_support.set_task_value(dbutils, "run_id", "abc")
    demo_support.print_and_exit(dbutils, {"b": 2, "a": 1})

    assert dbutils.jobs.taskValues.calls == [("run_id", "abc")]
    assert json.loads(dbutils.notebook.exited_with) == {"a": 1, "b": 2}


def test_set_task_value_ignores_unavailable_task_values():
    class _TaskValues:
        def set(self, *, key, value):
            raise RuntimeError("not in workflow")

    dbutils = type("Dbutils", (), {"jobs": type("Jobs", (), {"taskValues": _TaskValues()})()})()

    demo_support.set_task_value(dbutils, "run_id", "abc")


def test_ensure_otel_tables_for_fq_tables_delegates_shared_catalog(monkeypatch):
    captured = {}

    def fake_ensure_tables(spark, catalog, schema, *, traces_table, logs_table, metrics_table):
        captured.update(
            {
                "spark": spark,
                "catalog": catalog,
                "schema": schema,
                "traces_table": traces_table,
                "logs_table": logs_table,
                "metrics_table": metrics_table,
            }
        )
        return {"traces": "created"}

    monkeypatch.setattr(demo_support, "ensure_otel_tables", fake_ensure_tables)
    spark = object()

    result = demo_support.ensure_otel_tables_for_fq_tables(
        spark,
        traces_table="main.obs.traces",
        logs_table="main.obs.logs",
        metrics_table="main.obs.metrics",
    )

    assert result == {"catalog": "main", "schema": "obs", "tables": {"traces": "created"}}
    assert captured == {
        "spark": spark,
        "catalog": "main",
        "schema": "obs",
        "traces_table": "traces",
        "logs_table": "logs",
        "metrics_table": "metrics",
    }

    with pytest.raises(AssertionError, match="same catalog.schema"):
        demo_support.ensure_otel_tables_for_fq_tables(
            spark,
            traces_table="main.obs.traces",
            logs_table="main.other.logs",
            metrics_table="main.obs.metrics",
        )
