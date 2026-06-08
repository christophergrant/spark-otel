from __future__ import annotations

from argparse import Namespace
from types import SimpleNamespace

import pytest
from pyspark_otel_tools.mcp_server import _config_from_args
from pyspark_otel_tools.telemetry_query import (
    DatabricksStatementExecutor,
    OtelTelemetryQueryService,
    TelemetryQueryConfig,
    TelemetryQueryError,
    _env_int,
    _is_missing_table_error,
    _quote_uc_table_name,
    _resolve_table_arg,
    _statement_error_message,
)

from pyspark_otel.config import DatabricksTables


class FakeExecutor:
    def __init__(self, responses: list[object]):
        self._responses = list(responses)
        self.calls: list[dict[str, object]] = []

    def execute(self, statement: str, *, row_limit: int | None = None) -> list[dict[str, object]]:
        self.calls.append({"statement": statement, "row_limit": row_limit})
        if not self._responses:
            raise AssertionError("No fake response left for execute()")
        response = self._responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def _config(*, logs: str = "main.otel.otel_logs", metrics: str = "main.otel.otel_metrics") -> TelemetryQueryConfig:
    return TelemetryQueryConfig(
        warehouse_id="wh-123",
        host="https://example.cloud.databricks.com",
        profile="TEST",
        tables=DatabricksTables(
            traces="main.otel.otel_spans",
            logs=logs,
            metrics=metrics,
        ),
    )


class _State:
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELED = "CANCELED"
    CLOSED = "CLOSED"
    PENDING = "PENDING"


class _SqlService:
    StatementState = _State
    Disposition = SimpleNamespace(INLINE="INLINE")
    Format = SimpleNamespace(JSON_ARRAY="JSON_ARRAY")
    ExecuteStatementRequestOnWaitTimeout = SimpleNamespace(CONTINUE="CONTINUE")


def _response(
    *,
    state=_State.SUCCEEDED,
    statement_id="stmt-1",
    columns=None,
    rows=None,
    next_chunk_index=None,
    error=None,
):
    return SimpleNamespace(
        statement_id=statement_id,
        status=SimpleNamespace(state=state, error=error),
        manifest=SimpleNamespace(
            schema=SimpleNamespace(columns=[SimpleNamespace(name=name) for name in (columns or [])])
        ),
        result=SimpleNamespace(data_array=rows or [], next_chunk_index=next_chunk_index),
    )


def test_from_env_builds_default_tables():
    config = TelemetryQueryConfig.from_env(
        {
            "PYSPARK_OTEL_MCP_WAREHOUSE_ID": "wh-123",
            "PYSPARK_OTEL_CATALOG": "main",
            "PYSPARK_OTEL_SCHEMA": "otel",
        }
    )

    assert config.warehouse_id == "wh-123"
    assert config.tables.traces == "main.otel.otel_spans"
    assert config.tables.logs == "main.otel.otel_logs"
    assert config.tables.metrics == "main.otel.otel_metrics"


@pytest.mark.parametrize(
    ("build_config", "message"),
    [
        (
            lambda: TelemetryQueryConfig.from_env({"PYSPARK_OTEL_CATALOG": "main", "PYSPARK_OTEL_SCHEMA": "otel"}),
            "warehouse_id is required",
        ),
        (
            lambda: TelemetryQueryConfig.from_env(
                {"PYSPARK_OTEL_MCP_WAREHOUSE_ID": "wh-123", "PYSPARK_OTEL_TRACES_TABLE": "off"}
            ),
            "A traces table is required",
        ),
        (
            lambda: TelemetryQueryConfig(
                warehouse_id="wh-123",
                tables=DatabricksTables(traces="main.otel.otel_spans"),
                max_limit=0,
            ).validate(),
            "max_limit must be > 0",
        ),
        (
            lambda: TelemetryQueryConfig(
                warehouse_id="wh-123",
                tables=DatabricksTables(traces="main.otel.otel_spans"),
                default_days=31,
                max_days=30,
            ).validate(),
            "default_days must be <= max_days",
        ),
    ],
)
def test_config_rejects_invalid_values(build_config, message):
    with pytest.raises(ValueError, match=message):
        build_config()


def test_table_and_env_helpers_validate_expected_shapes():
    assert _resolve_table_arg("none", catalog="main", schema="otel", default_name="otel_logs") == ""
    assert _resolve_table_arg("", catalog="main", schema="otel", default_name="otel_logs") == "main.otel.otel_logs"
    assert _resolve_table_arg("logs", catalog="main", schema="otel", default_name="otel_logs") == "main.otel.logs"
    assert _quote_uc_table_name("main.otel.otel-spans") == "`main`.`otel`.`otel-spans`"
    assert _env_int({"COUNT": "bad"}, "COUNT", 7) == 7
    assert _is_missing_table_error("relation does not exist")

    with pytest.raises(ValueError, match="not fully-qualified"):
        _resolve_table_arg("logs", catalog="", schema="", default_name="otel_logs")

    with pytest.raises(ValueError, match="Unsupported UC identifier"):
        _quote_uc_table_name("main.otel.otel spans")


def test_statement_executor_collects_inline_rows_and_chunks():
    executor = DatabricksStatementExecutor(_config())
    executor._sql_service = _SqlService
    executor._statement_api = SimpleNamespace(
        get_statement_result_chunk_n=lambda statement_id, chunk_index: SimpleNamespace(
            data_array=[["chunked", "2"]],
            next_chunk_index=None,
        )
    )
    response = _response(
        columns=["name", "count"],
        rows=[["inline", "1"]],
        next_chunk_index=0,
    )

    rows = executor._collect_rows(response)

    assert rows == [{"name": "inline", "count": "1"}, {"name": "chunked", "count": "2"}]


def test_statement_executor_rows_fall_back_to_generated_column_names():
    assert DatabricksStatementExecutor._rows_from_data_array([], [["a", "b"]]) == [
        {"column_0": "a", "column_1": "b"}
    ]


def test_statement_executor_polls_until_succeeded(monkeypatch):
    sleep_calls = []
    monkeypatch.setattr("pyspark_otel_tools.telemetry_query.time.sleep", lambda seconds: sleep_calls.append(seconds))
    executor = DatabricksStatementExecutor(_config())
    executor._sql_service = _SqlService
    executor._statement_api = SimpleNamespace(get_statement=lambda statement_id: _response(state=_State.SUCCEEDED))

    result = executor._await_terminal_state(_response(state=_State.PENDING))

    assert result.status.state == _State.SUCCEEDED
    assert sleep_calls == [1.0]


def test_statement_executor_rejects_bad_running_and_terminal_states(monkeypatch):
    executor = DatabricksStatementExecutor(_config())
    executor._sql_service = _SqlService
    executor._statement_api = SimpleNamespace(get_statement=lambda statement_id: _response(state=_State.PENDING))

    with pytest.raises(TelemetryQueryError, match="no statement_id"):
        executor._await_terminal_state(_response(state=_State.PENDING, statement_id=""))

    clock = iter([0, 100, 0])
    monkeypatch.setattr("pyspark_otel_tools.telemetry_query.time.monotonic", lambda: next(clock))
    with pytest.raises(TelemetryQueryError, match="did not complete"):
        executor._await_terminal_state(_response(state=_State.PENDING, statement_id="stmt-timeout"))

    class _Error:
        def as_dict(self):
            return {"message": "boom"}

    with pytest.raises(TelemetryQueryError, match="boom"):
        executor._await_terminal_state(_response(state=_State.FAILED, error=_Error()))


def test_statement_error_message_falls_back_to_state_and_generic_text():
    assert _statement_error_message(SimpleNamespace(status=None)) == (
        "Databricks SQL statement failed without a status payload"
    )
    assert _statement_error_message(SimpleNamespace(status=SimpleNamespace(error=None, state=_State.CANCELED))) == (
        "Databricks SQL statement failed with state CANCELED"
    )
    assert _statement_error_message(SimpleNamespace(status=SimpleNamespace(error=None, state=None))) == (
        "Databricks SQL statement failed"
    )


def test_describe_databricks_run_requires_a_filter():
    service = OtelTelemetryQueryService(_config(), FakeExecutor([]))

    with pytest.raises(ValueError, match="job_id or run_id"):
        service.describe_databricks_run()


def test_describe_databricks_run_requires_numeric_ids():
    service = OtelTelemetryQueryService(_config(), FakeExecutor([]))

    with pytest.raises(ValueError, match="job_id must be numeric"):
        service.describe_databricks_run(job_id="abc")


def test_recent_error_logs_requires_numeric_ids():
    service = OtelTelemetryQueryService(_config(), FakeExecutor([]))

    with pytest.raises(ValueError, match="run_id must be numeric"):
        service.recent_error_logs(run_id="not-a-number")


def test_describe_databricks_run_shapes_summary_and_logs():
    executor = FakeExecutor(
        [
            [
                {
                    "first_seen": "2026-03-07T01:00:00Z",
                    "last_seen": "2026-03-07T01:05:00Z",
                    "span_count": 42,
                    "trace_count": 3,
                    "error_span_count": 1,
                }
            ],
            [{"name": "spark.job 10", "span_count": 2, "error_span_count": 0, "max_duration_ms": 12.3}],
            [{"spark_job_id": "10", "duration_ms": 12.3, "status_code": "STATUS_CODE_OK"}],
            [{"severity_text": "ERROR", "message": "shuffle fetch failed"}],
        ]
    )
    service = OtelTelemetryQueryService(_config(), executor)

    result = service.describe_databricks_run(job_id="123", run_id="456", days=14, include_logs=True, limit=5)

    assert result["summary"]["span_count"] == 42
    assert result["spark_jobs"][0]["spark_job_id"] == "10"
    assert result["recent_logs"][0]["severity_text"] == "ERROR"
    assert '$["databricks.job.id"]' in executor.calls[0]["statement"]
    assert any('$["databricks.job.run.id"]' in call["statement"] for call in executor.calls)
    assert any('$["spark.job.id"]' in call["statement"] for call in executor.calls)
    assert "'123'" in executor.calls[0]["statement"]
    assert "'456'" in executor.calls[0]["statement"]


def test_find_databricks_run_candidates_returns_signal_summary_rows():
    executor = FakeExecutor(
        [
            [
                {
                    "service_name": "otel-kitchen-sink-classic",
                    "databricks_run_id": "456",
                    "first_seen": "2026-03-31T00:40:00Z",
                    "last_seen": "2026-03-31T00:47:49Z",
                    "span_count": 4267,
                    "trace_count": 42,
                    "log_count": 4222,
                    "metric_count": 35832,
                    "signal_count": 3,
                }
            ]
        ]
    )
    service = OtelTelemetryQueryService(_config(), executor)

    result = service.find_databricks_run_candidates(job_id="123", run_id="456", days=14, limit=5)

    assert result["filters"]["databricks_job_id"] == "123"
    assert result["filters"]["databricks_run_id"] == "456"
    assert result["candidates"][0]["service_name"] == "otel-kitchen-sink-classic"
    statement = executor.calls[0]["statement"]
    assert "signal_rows AS" in statement
    assert "signal_count" in statement
    assert '$["databricks.job.id"]' in statement
    assert '$["databricks.job.run.id"]' in statement


def test_recent_error_logs_skips_when_logs_are_not_configured():
    service = OtelTelemetryQueryService(_config(logs=""), FakeExecutor([]))

    logs, notes = service.recent_error_logs(job_id="123")

    assert logs == []
    assert notes == ["No logs table is configured for this telemetry server."]


def test_top_spill_jobs_falls_back_to_metrics_when_logs_table_is_missing():
    executor = FakeExecutor(
        [
            TelemetryQueryError("TABLE_OR_VIEW_NOT_FOUND: main.otel.otel_logs"),
            [{"spark_job_id": "77", "disk_bytes_spilled": 2048}],
        ]
    )
    service = OtelTelemetryQueryService(_config(), executor)

    result = service.top_spill_jobs(days=3, limit=10)

    assert result["source"] == "stage_metrics"
    assert result["coverage"] == "disk_spill_only"
    assert result["jobs"][0]["spark_job_id"] == "77"
    assert any("falling back to metrics" in note for note in result["notes"])


def test_recent_error_logs_sql_uses_numeric_task_ids():
    service = OtelTelemetryQueryService(_config(), FakeExecutor([]))

    statement = service._recent_error_logs_sql(7, "1 = 1", 10)

    assert '$["spark.task.id"]' in statement
    assert "'BIGINT'" in statement


def test_top_spill_jobs_sql_filters_on_numeric_task_ids():
    service = OtelTelemetryQueryService(_config(), FakeExecutor([]))

    statement = service._top_spill_jobs_from_logs_sql(7, 10, job_id="", run_id="")

    assert '$["spark.task.id"]' in statement
    assert "'BIGINT'" in statement


def test_draft_databricks_run_rca_identifies_missing_table_and_spill():
    executor = FakeExecutor(
        [
            [
                {
                    "first_seen": "2026-03-07T01:00:00Z",
                    "last_seen": "2026-03-07T01:05:00Z",
                    "span_count": 42,
                    "trace_count": 3,
                    "error_span_count": 1,
                }
            ],
            [{"name": "spark.sql", "span_count": 2, "error_span_count": 1, "max_duration_ms": 12.3}],
            [
                {
                    "spark_job_id": "10",
                    "duration_ms": 12.3,
                    "status_code": "STATUS_CODE_ERROR",
                    "status_message": "TABLE_OR_VIEW_NOT_FOUND",
                }
            ],
            [
                {
                    "severity_text": "ERROR",
                    "message": "AnalysisException: TABLE_OR_VIEW_NOT_FOUND: The table or view foo does not exist",
                    "spark_task_failure_reason": None,
                }
            ],
            [
                {
                    "spark_job_id": "10",
                    "disk_bytes_spilled": 1024,
                    "memory_bytes_spilled": 3072,
                    "total_bytes_spilled": 4096,
                }
            ],
        ]
    )
    service = OtelTelemetryQueryService(_config(), executor)

    result = service.draft_databricks_run_rca(job_id="123", days=14, limit=5)

    categories = {finding["category"] for finding in result["likely_root_causes"]}
    assert "missing_table_or_relation" in categories
    assert "spill_or_memory_pressure" in categories
    assert any("Observed 1 error span" in item for item in result["evidence"])
    assert any("Verify the referenced catalog" in item for item in result["recommended_next_steps"])


def test_draft_databricks_run_rca_reports_insufficient_signal_when_run_is_clean():
    executor = FakeExecutor(
        [
            [
                {
                    "first_seen": "2026-03-07T01:00:00Z",
                    "last_seen": "2026-03-07T01:05:00Z",
                    "span_count": 42,
                    "trace_count": 3,
                    "error_span_count": 0,
                }
            ],
            [{"name": "spark.sql", "span_count": 2, "error_span_count": 0, "max_duration_ms": 12.3}],
            [{"spark_job_id": "10", "duration_ms": 12.3, "status_code": "STATUS_CODE_OK", "status_message": ""}],
            [],
            [],
        ]
    )
    service = OtelTelemetryQueryService(_config(), executor)

    result = service.draft_databricks_run_rca(job_id="123", days=14, limit=5)

    assert result["likely_root_causes"][0]["category"] == "insufficient_signal"
    assert result["recent_logs"] == []


def test_draft_databricks_run_rca_reports_expected_spill_failures_as_notes():
    executor = FakeExecutor(
        [
            [{"span_count": 1, "error_span_count": 1}],
            [{"name": "spark.sql", "error_span_count": 1, "max_duration_ms": 12.3}],
            [{"spark_job_id": "10", "status_code": "STATUS_CODE_ERROR", "status_message": "boom"}],
            [],
        ]
    )
    service = OtelTelemetryQueryService(_config(logs="", metrics=""), executor)

    result = service.draft_databricks_run_rca(job_id="123", days=14, limit=5)

    assert result["spill_summary"] is None
    assert any("Spill analysis unavailable" in note for note in result["notes"])
    assert any("metrics table is required" in note.lower() for note in result["notes"])


def test_draft_databricks_run_rca_propagates_unexpected_spill_errors():
    executor = FakeExecutor(
        [
            [{"span_count": 1, "error_span_count": 1}],
            [{"name": "spark.sql", "error_span_count": 1, "max_duration_ms": 12.3}],
            [{"spark_job_id": "10", "status_code": "STATUS_CODE_ERROR", "status_message": "boom"}],
            [],
        ]
    )
    service = OtelTelemetryQueryService(_config(), executor)

    def _boom(**kwargs):
        raise RuntimeError("unexpected spill bug")

    service.top_spill_jobs = _boom  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="unexpected spill bug"):
        service.draft_databricks_run_rca(job_id="123", days=14, limit=5)


def test_config_from_args_supports_fully_qualified_tables_without_env(monkeypatch):
    monkeypatch.delenv("PYSPARK_OTEL_MCP_WAREHOUSE_ID", raising=False)
    monkeypatch.delenv("PYSPARK_OTEL_CATALOG", raising=False)
    monkeypatch.delenv("PYSPARK_OTEL_SCHEMA", raising=False)

    config = _config_from_args(
        Namespace(
            warehouse_id="wh-123",
            host="https://example.cloud.databricks.com",
            profile="TEST",
            catalog="",
            schema="",
            traces_table="main.otel.otel_spans",
            logs_table="none",
            metrics_table="main.otel.otel_metrics",
            default_days=None,
            max_days=None,
            max_limit=None,
            wait_timeout="",
            max_poll_seconds=None,
        )
    )

    assert config.warehouse_id == "wh-123"
    assert config.tables.traces == "main.otel.otel_spans"
    assert config.tables.logs == ""
    assert config.tables.metrics == "main.otel.otel_metrics"
