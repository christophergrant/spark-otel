from __future__ import annotations

import json
import subprocess
import urllib.error

import pytest
from pyspark_otel_tools.grafana_job_view import (
    DatabricksCliStatementExecutor,
    GrafanaClient,
    GrafanaSignalSummary,
    TempoTraceHit,
    build_dashboard_model,
    build_dashboard_url,
    build_trace_explore_url,
    candidate_identity,
    candidate_time_window,
    select_best_candidate,
    select_best_trace,
    trace_time_window,
)
from pyspark_otel_tools.telemetry_query import TelemetryQueryConfig, TelemetryQueryError

from pyspark_otel.config import DatabricksTables


def test_select_best_candidate_prefers_cross_signal_service():
    candidates = [
        {
            "service_name": "svc-a",
            "databricks_run_id": "1",
            "last_seen": "2026-03-31T20:00:00Z",
            "signal_count": 3,
        },
        {
            "service_name": "svc-b",
            "databricks_run_id": "2",
            "last_seen": "2026-03-31T21:00:00Z",
            "signal_count": 3,
        },
    ]
    summaries = {
        candidate_identity(candidates[0]): GrafanaSignalSummary(log_count=10, trace_count=2, metric_series_count=3),
        candidate_identity(candidates[1]): GrafanaSignalSummary(log_count=1, trace_count=0, metric_series_count=1),
    }

    selected = select_best_candidate(candidates, summaries)

    assert selected is not None
    assert selected.candidate["service_name"] == "svc-a"


def test_candidate_time_window_adds_padding():
    start, end = candidate_time_window(
        {
            "first_seen": "2026-03-31T20:00:00Z",
            "last_seen": "2026-03-31T20:05:00Z",
        },
        pad_seconds=120,
    )

    assert start == 1774987080
    assert end == 1774987620


def test_build_dashboard_model_uses_expected_datasources():
    dashboard = build_dashboard_model(
        datasource_uids={
            "loki": "loki-uid",
            "tempo": "tempo-uid",
            "prometheus": "prom-uid",
        }
    )

    assert dashboard["uid"] == "pyspark-otel-job-view"
    assert dashboard["panels"][1]["datasource"]["uid"] == "tempo-uid"
    assert dashboard["panels"][2]["datasource"]["uid"] == "loki-uid"
    assert dashboard["panels"][3]["datasource"]["uid"] == "prom-uid"


def test_build_dashboard_url_contains_vars_and_time_range():
    url = build_dashboard_url(
        "https://graf.gran.systems:3443",
        dashboard_uid="otel-job-view",
        service_name="svc",
        job_id="123",
        run_id="456",
        start_seconds=100,
        end_seconds=200,
    )

    assert url.startswith("https://graf.gran.systems:3443/d/otel-job-view?")
    assert "from=100000" in url
    assert "to=200000" in url
    assert "var-service_name=svc" in url
    assert "var-job_id=123" in url
    assert "var-run_id=456" in url


def test_build_dashboard_url_caps_overwide_ranges():
    url = build_dashboard_url(
        "https://graf.gran.systems:3443",
        dashboard_uid="otel-job-view",
        service_name="svc",
        job_id="123",
        start_seconds=0,
        end_seconds=700000,
    )

    assert "from=95800000" in url
    assert "to=700000000" in url


def test_select_best_trace_prefers_spark_and_longer_duration():
    traces = [
        TempoTraceHit(
            trace_id="a",
            root_service_name="svc",
            root_trace_name="release.gate.trace",
            start_time_unix_nano=1000,
            duration_ms=300,
        ),
        TempoTraceHit(
            trace_id="b",
            root_service_name="svc",
            root_trace_name="release.gate.spark",
            start_time_unix_nano=2000,
            duration_ms=200,
        ),
    ]

    selected = select_best_trace(traces)

    assert selected is not None
    assert selected.trace_id == "b"


def test_select_best_trace_prefers_python_root_over_shorter_spark_trace():
    traces = [
        TempoTraceHit(
            trace_id="python-root",
            root_service_name="svc",
            root_trace_name="e2e.simple_sql",
            start_time_unix_nano=1000,
            duration_ms=100,
        ),
        TempoTraceHit(
            trace_id="spark-root",
            root_service_name="svc",
            root_trace_name="spark.job 44",
            start_time_unix_nano=2000,
            duration_ms=1000,
        ),
    ]

    selected = select_best_trace(traces)

    assert selected is not None
    assert selected.trace_id == "python-root"


def test_build_trace_explore_url_contains_traceql_query():
    url = build_trace_explore_url(
        "https://graf.gran.systems:3443",
        trace_id="abc123",
        start_seconds=100,
        end_seconds=200,
    )

    assert url.startswith("https://graf.gran.systems:3443/explore?orgId=1&left=")
    assert "abc123" in url
    assert "traceql" in url


def test_trace_time_window_uses_trace_bounds():
    trace = TempoTraceHit(
        trace_id="abc123",
        root_service_name="svc",
        root_trace_name="svc.spark",
        start_time_unix_nano=2_000_000_000,
        duration_ms=5000,
    )

    start, end = trace_time_window(trace, pad_seconds=60)

    assert start == 0
    assert end >= 300


def test_databricks_cli_executor_executes_statement_and_collects_chunks(monkeypatch):
    config = TelemetryQueryConfig(
        warehouse_id="wh-123",
        tables=DatabricksTables(traces="my_catalog.otel.otel_spans"),
        host="https://workspace.databricks.com",
        max_poll_seconds=10,
        poll_interval_seconds=0.01,
    )
    executor = DatabricksCliStatementExecutor(config)
    calls = []

    def fake_request(method, path, payload=None):
        calls.append((method, path, payload))
        if method == "POST":
            return {"statement_id": "stmt-1", "status": {"state": "PENDING"}}
        if path == "/api/2.0/sql/statements/stmt-1":
            return {
                "statement_id": "stmt-1",
                "status": {"state": "SUCCEEDED"},
                "manifest": {"schema": {"columns": [{"name": "name"}, {"name": "count"}]}},
                "result": {"data_array": [["inline", "1"]], "next_chunk_index": 0},
            }
        if path == "/api/2.0/sql/statements/stmt-1/result/chunks/0":
            return {"data_array": [["chunk", "2"]], "next_chunk_index": None}
        raise AssertionError(f"unexpected request: {method} {path}")

    monkeypatch.setattr(executor, "_request_json", fake_request)
    monkeypatch.setattr("pyspark_otel_tools.grafana_job_view.time.sleep", lambda _seconds: None)

    rows = executor.execute("select 1", row_limit=5)

    assert rows == [{"name": "inline", "count": "1"}, {"name": "chunk", "count": "2"}]
    assert calls[0] == (
        "POST",
        "/api/2.0/sql/statements/",
        {
            "statement": "select 1",
            "warehouse_id": "wh-123",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
            "on_wait_timeout": "CONTINUE",
            "wait_timeout": "10s",
            "row_limit": 5,
        },
    )


def test_databricks_cli_executor_reports_bad_statement_states(monkeypatch):
    config = TelemetryQueryConfig(
        warehouse_id="wh-123",
        tables=DatabricksTables(traces="my_catalog.otel.otel_spans"),
        host="https://workspace.databricks.com",
        max_poll_seconds=1,
    )
    executor = DatabricksCliStatementExecutor(config)

    with pytest.raises(TelemetryQueryError, match="no statement_id"):
        executor._await_terminal_state({"status": {"state": "PENDING"}})

    clock = iter([0, 2, 0])
    monkeypatch.setattr("pyspark_otel_tools.grafana_job_view.time.monotonic", lambda: next(clock))
    with pytest.raises(TelemetryQueryError, match="did not complete"):
        executor._await_terminal_state({"statement_id": "stmt-timeout", "status": {"state": "PENDING"}})

    with pytest.raises(TelemetryQueryError, match="bad SQL"):
        executor._await_terminal_state(
            {"statement_id": "stmt-1", "status": {"state": "FAILED", "error": {"message": "bad SQL"}}}
        )


def test_databricks_cli_executor_host_and_token_error_paths(monkeypatch):
    config = TelemetryQueryConfig(
        warehouse_id="wh-123",
        tables=DatabricksTables(traces="my_catalog.otel.otel_spans"),
    )
    executor = DatabricksCliStatementExecutor(config)
    monkeypatch.setattr(executor, "_auth_env", lambda: {})

    with pytest.raises(TelemetryQueryError, match="no DATABRICKS_HOST"):
        executor._host_url()

    def fake_run(args, check, capture_output, text):
        return subprocess.CompletedProcess(args=args, returncode=1, stdout="", stderr="not logged in")

    monkeypatch.setattr("pyspark_otel_tools.grafana_job_view.subprocess.run", fake_run)
    monkeypatch.setattr(
        executor,
        "_auth_env",
        lambda: {"DATABRICKS_AUTH_TYPE": "pat", "DATABRICKS_HOST": "https://workspace.databricks.com"},
    )

    with pytest.raises(TelemetryQueryError, match="Could not resolve Databricks access token"):
        executor._access_token()


def test_databricks_cli_executor_fetches_oauth_m2m_token(monkeypatch):
    config = TelemetryQueryConfig(
        warehouse_id="wh-123",
        tables=DatabricksTables(traces="my_catalog.otel.otel_spans"),
        profile="zerobus-sp",
    )
    executor = DatabricksCliStatementExecutor(config)

    def fake_run(args, check, capture_output, text):
        if args[:3] == ["databricks", "auth", "token"]:
            return subprocess.CompletedProcess(
                args=args,
                returncode=1,
                stdout="",
                stderr="profile uses M2M authentication",
            )
        if args[:3] == ["databricks", "auth", "env"]:
            payload = {
                "env": {
                    "DATABRICKS_AUTH_TYPE": "oauth-m2m",
                    "DATABRICKS_CLIENT_ID": "client-id",
                    "DATABRICKS_CLIENT_SECRET": "client-secret",
                    "DATABRICKS_HOST": "https://workspace.databricks.com",
                }
            }
            return subprocess.CompletedProcess(args=args, returncode=0, stdout=json.dumps(payload), stderr="")
        raise AssertionError(f"unexpected subprocess args: {args}")

    class _FakeResponse:
        def __init__(self, payload):
            self._payload = payload

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def read(self):
            return json.dumps(self._payload).encode("utf-8")

    requests = []

    def fake_urlopen(req, timeout):
        requests.append(
            {
                "url": req.full_url,
                "auth": req.get_header("Authorization"),
                "content_type": req.get_header("Content-Type"),
                "body": req.data.decode("utf-8"),
                "timeout": timeout,
            }
        )
        return _FakeResponse({"access_token": "oauth-token"})

    monkeypatch.setattr("pyspark_otel_tools.grafana_job_view.subprocess.run", fake_run)
    monkeypatch.setattr("pyspark_otel_tools.grafana_job_view.urllib.request.urlopen", fake_urlopen)

    token = executor._access_token()

    assert token == "oauth-token"
    assert requests == [
        {
            "url": "https://workspace.databricks.com/oidc/v1/token",
            "auth": "Basic Y2xpZW50LWlkOmNsaWVudC1zZWNyZXQ=",
            "content_type": None,
            "body": "grant_type=client_credentials&scope=all-apis",
            "timeout": 60,
        }
    ]


def test_grafana_client_datasource_summary_and_traces():
    class FakeGrafana(GrafanaClient):
        def __init__(self):
            super().__init__(base_url="https://grafana.example.com", username="u", password="p")
            self.requests = []

        def _request_json(self, method, path, payload=None, *, params=None):
            self.requests.append((method, path, payload, params))
            if path == "/api/datasources":
                return [
                    {"type": "loki", "uid": "loki-uid"},
                    {"type": "tempo", "uid": "tempo-uid"},
                    {"type": "prometheus", "uid": "prom-uid"},
                    {"type": "", "uid": "ignored"},
                ]
            if path.endswith("/loki/api/v1/query_range"):
                return {"data": {"result": [{"values": [["2000000000", "second"], ["1000000000", "first"]]}]}}
            if path.endswith("/api/search"):
                return {
                    "traces": [
                        {
                            "traceID": "trace-1",
                            "rootServiceName": "svc",
                            "rootTraceName": "spark.sql",
                            "startTimeUnixNano": "2000000000",
                            "durationMs": 123,
                        },
                        {"traceID": "", "rootTraceName": "ignored"},
                    ]
                }
            if path.endswith("/api/v1/query"):
                return {"data": {"result": [{"metric": {"__name__": "spark_rows"}}, {"metric": {}}]}}
            raise AssertionError(f"unexpected Grafana request: {path}")

    client = FakeGrafana()

    assert client.datasource_uids() == {"loki": "loki-uid", "tempo": "tempo-uid", "prometheus": "prom-uid"}
    summary = client.signal_summary("svc", start_seconds=1, end_seconds=2)
    traces = client.tempo_traces("svc", start_seconds=1, end_seconds=2)

    assert summary == GrafanaSignalSummary(
        log_count=2,
        trace_count=2,
        metric_series_count=1,
        sample_log_message="second",
        sample_trace_name="spark.sql",
        sample_metric_name="spark_rows",
    )
    assert traces == [
        TempoTraceHit(
            trace_id="trace-1",
            root_service_name="svc",
            root_trace_name="spark.sql",
            start_time_unix_nano=2_000_000_000,
            duration_ms=123,
        )
    ]


def test_grafana_client_candidate_queries_group_loki_and_prometheus():
    class FakeGrafana(GrafanaClient):
        def __init__(self):
            super().__init__(base_url="https://grafana.example.com", username="u", password="p")

        def datasource_uids(self):
            return {"loki": "loki-uid", "prometheus": "prom-uid"}

        def _request_json(self, method, path, payload=None, *, params=None):
            if path.endswith("/loki/api/v1/query_range"):
                return {
                    "data": {
                        "result": [
                            {
                                "stream": {"service_name": "svc", "databricks_job_run_id": "456"},
                                "values": [["3000000000", "latest"], ["1000000000", "earliest"]],
                            },
                            {
                                "stream": {"service_name": "svc", "databricks_job_run_id": "456"},
                                "values": [["2000000000", "middle"]],
                            },
                            {"stream": {"service_name": ""}, "values": [["1", "ignored"]]},
                        ]
                    }
                }
            if path.endswith("/api/v1/series"):
                return {
                    "data": [
                        {"service_name": "svc", "databricks_job_run_id": "456", "__name__": "rows"},
                        {"service_name": "svc", "databricks_job_run_id": "456", "__name__": "duration"},
                        {"service_name": "", "__name__": "ignored"},
                    ]
                }
            raise AssertionError(f"unexpected Grafana request: {path}")

    client = FakeGrafana()

    loki_candidates = client.loki_job_candidates("123", start_seconds=1, end_seconds=5)
    prom_candidates = client.prometheus_job_candidates("123", start_seconds=1, end_seconds=5)

    assert loki_candidates[0]["service_name"] == "svc"
    assert loki_candidates[0]["databricks_run_id"] == "456"
    assert loki_candidates[0]["log_count"] == 3
    assert loki_candidates[0]["first_seen"] == "1970-01-01T00:00:01Z"
    assert loki_candidates[0]["last_seen"] == "1970-01-01T00:00:03Z"
    assert prom_candidates[0]["metric_count"] == 2
    assert prom_candidates[0]["source"] == "grafana_prometheus"


def test_grafana_client_handles_missing_datasources_and_safe_signal_errors():
    client = GrafanaClient(base_url="https://grafana.example.com", username="u", password="p")

    assert client.tempo_traces("svc", start_seconds=1, end_seconds=2, datasource_uids={"tempo": ""}) == []
    assert client._loki_lines("", service_name="svc", start_seconds=1, end_seconds=2) == []
    assert client._tempo_root_traces("", service_name="svc", start_seconds=1, end_seconds=2) == []
    assert client._prom_metric_names("", service_name="svc", start_seconds=1, end_seconds=2) == set()

    error = urllib.error.HTTPError("https://grafana.example.com", 404, "not found", hdrs=None, fp=None)
    assert client._safe_signal_call(lambda: (_ for _ in ()).throw(error), default=["fallback"]) == ["fallback"]


def test_grafana_client_ensure_dashboard_and_request_json(monkeypatch):
    captured_requests = []

    class _FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def read(self):
            return json.dumps({"status": "ok"}).encode("utf-8")

    def fake_urlopen(req, timeout):
        captured_requests.append(
            {
                "url": req.full_url,
                "method": req.get_method(),
                "auth": req.get_header("Authorization"),
                "body": json.loads(req.data.decode("utf-8")) if req.data else None,
                "timeout": timeout,
            }
        )
        return _FakeResponse()

    monkeypatch.setattr("pyspark_otel_tools.grafana_job_view.urllib.request.urlopen", fake_urlopen)
    client = GrafanaClient(base_url="https://grafana.example.com/", username="user", password="pass")

    response = client.ensure_dashboard(
        dashboard_uid="custom",
        title="Custom",
        datasource_uids={"loki": "loki", "tempo": "tempo", "prometheus": "prom"},
    )
    get_response = client._request_json("GET", "/api/search", params={"query": "spark job", "none": None})

    assert response == {"status": "ok"}
    assert get_response == {"status": "ok"}
    assert captured_requests[0]["url"] == "https://grafana.example.com/api/dashboards/db"
    assert captured_requests[0]["method"] == "POST"
    assert captured_requests[0]["auth"] == "Basic dXNlcjpwYXNz"
    assert captured_requests[0]["body"]["dashboard"]["uid"] == "custom"
    assert captured_requests[1]["url"] == "https://grafana.example.com/api/search?query=spark+job"
