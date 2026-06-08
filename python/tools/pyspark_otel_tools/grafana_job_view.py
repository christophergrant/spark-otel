"""Helpers for resolving Databricks jobs into Grafana views."""

from __future__ import annotations

import base64
import json
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from pyspark_otel_tools.telemetry_query import TelemetryQueryConfig, TelemetryQueryError

_DEFAULT_DASHBOARD_UID = "pyspark-otel-job-view"
_DEFAULT_DASHBOARD_TITLE = "PySpark OTel Job View"
_TEMPO_MAX_RANGE_SECONDS = 604200


@dataclass(frozen=True)
class GrafanaSignalSummary:
    log_count: int
    trace_count: int
    metric_series_count: int
    sample_log_message: str = ""
    sample_trace_name: str = ""
    sample_metric_name: str = ""

    @property
    def signal_count(self) -> int:
        return int(self.log_count > 0) + int(self.trace_count > 0) + int(self.metric_series_count > 0)


@dataclass(frozen=True)
class CandidateSelection:
    candidate: dict[str, Any]
    signals: GrafanaSignalSummary


@dataclass(frozen=True)
class TempoTraceHit:
    trace_id: str
    root_service_name: str
    root_trace_name: str
    start_time_unix_nano: int
    duration_ms: int


class DatabricksCliStatementExecutor:
    """Execute Databricks SQL statements using CLI-derived host and token."""

    def __init__(self, config: TelemetryQueryConfig):
        self._config = config
        self._host = ""
        self._token = ""
        self._auth_env_cache: dict[str, str] | None = None

    def execute(self, statement: str, *, row_limit: int | None = None) -> list[dict[str, Any]]:
        response = self._request_json(
            "POST",
            "/api/2.0/sql/statements/",
            {
                "statement": statement,
                "warehouse_id": self._config.warehouse_id,
                "disposition": "INLINE",
                "format": "JSON_ARRAY",
                "on_wait_timeout": "CONTINUE",
                "wait_timeout": self._config.statement_wait_timeout,
                "row_limit": row_limit,
            },
        )
        response = self._await_terminal_state(response)
        return self._collect_rows(response)

    def _await_terminal_state(self, response: dict[str, Any]) -> dict[str, Any]:
        deadline = time.monotonic() + self._config.max_poll_seconds
        terminal_states = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
        while True:
            state = str(((response.get("status") or {}).get("state")) or "")
            if state in terminal_states:
                break
            statement_id = str(response.get("statement_id") or "").strip()
            if not statement_id:
                raise TelemetryQueryError("Statement execution returned no statement_id while still running")
            if time.monotonic() >= deadline:
                raise TelemetryQueryError(
                    f"Statement {statement_id} did not complete within {self._config.max_poll_seconds} seconds"
                )
            time.sleep(self._config.poll_interval_seconds)
            response = self._request_json("GET", f"/api/2.0/sql/statements/{statement_id}")

        if str(((response.get("status") or {}).get("state")) or "") != "SUCCEEDED":
            message = (
                ((response.get("status") or {}).get("error") or {}).get("message")
                or ((response.get("status") or {}).get("error") or {}).get("error_code")
                or json.dumps(response.get("status") or {}, sort_keys=True)
            )
            raise TelemetryQueryError(str(message))
        return response

    def _collect_rows(self, response: dict[str, Any]) -> list[dict[str, Any]]:
        response_columns = (((response.get("manifest") or {}).get("schema") or {}).get("columns")) or []
        columns = [
            str((column or {}).get("name") or f"column_{index}")
            for index, column in enumerate(response_columns)
        ]
        rows = self._rows_from_data_array(columns, ((response.get("result") or {}).get("data_array")) or [])
        next_chunk_index = ((response.get("result") or {}).get("next_chunk_index"))
        statement_id = str(response.get("statement_id") or "").strip()
        while next_chunk_index is not None and statement_id:
            chunk = self._request_json(
                "GET",
                f"/api/2.0/sql/statements/{statement_id}/result/chunks/{int(next_chunk_index)}",
            )
            rows.extend(self._rows_from_data_array(columns, chunk.get("data_array") or []))
            next_chunk_index = chunk.get("next_chunk_index")
        return rows

    @staticmethod
    def _rows_from_data_array(columns: list[str], data_array: list[list[Any]]) -> list[dict[str, Any]]:
        if not columns:
            columns = [f"column_{index}" for index in range(len(data_array[0]))] if data_array else []
        return [{column: value for column, value in zip(columns, row)} for row in data_array]

    def _request_json(self, method: str, path: str, payload: Mapping[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self._host_url()}{path}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            url,
            data=data,
            headers={
                "Authorization": f"Bearer {self._access_token()}",
                "Content-Type": "application/json",
            },
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise TelemetryQueryError(f"Databricks API {method} {path} failed: {exc.code} {body}") from exc

    def _host_url(self) -> str:
        if self._host:
            return self._host
        if self._config.host:
            self._host = self._config.host.rstrip("/")
            return self._host
        env = self._auth_env()
        host = str(env.get("DATABRICKS_HOST") or "").strip()
        if not host:
            raise TelemetryQueryError("Databricks auth env returned no DATABRICKS_HOST")
        self._host = host.rstrip("/")
        return self._host

    def _access_token(self) -> str:
        if self._token:
            return self._token
        args = ["databricks", "auth", "token", "-o", "json"]
        if self._config.profile:
            args.extend(["--profile", self._config.profile])
        elif self._host:
            args.extend(["--host", self._host])
        result = subprocess.run(args, check=False, capture_output=True, text=True)
        if result.returncode == 0:
            token = str((json.loads(result.stdout) or {}).get("access_token") or "").strip()
            if not token:
                raise TelemetryQueryError("Databricks auth token returned no access_token")
            self._token = token
            return self._token

        auth_error = (result.stderr or result.stdout).strip()
        env = self._auth_env()
        auth_type = str(env.get("DATABRICKS_AUTH_TYPE") or "").strip().lower()
        if auth_type != "oauth-m2m":
            raise TelemetryQueryError(f"Could not resolve Databricks access token via CLI: {auth_error}")

        client_id = str(env.get("DATABRICKS_CLIENT_ID") or "").strip()
        client_secret = str(env.get("DATABRICKS_CLIENT_SECRET") or "").strip()
        host = str(env.get("DATABRICKS_HOST") or "").strip() or self._host_url()
        if not client_id or not client_secret or not host:
            raise TelemetryQueryError("Databricks auth env did not include complete oauth-m2m credentials")

        token_url = self._oauth_token_endpoint(host.rstrip("/"))
        form = urllib.parse.urlencode(
            {
                "grant_type": "client_credentials",
                "scope": "all-apis",
            }
        ).encode("utf-8")
        basic_auth = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode("ascii")
        req = urllib.request.Request(
            token_url,
            data=form,
            headers={
                "Authorization": f"Basic {basic_auth}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise TelemetryQueryError(f"Databricks oauth-m2m token request failed: {exc.code} {body}") from exc
        token = str((payload or {}).get("access_token") or "").strip()
        if not token:
            raise TelemetryQueryError("Databricks oauth-m2m token response returned no access_token")
        self._token = token
        return self._token

    def _auth_env(self) -> dict[str, str]:
        if self._auth_env_cache is not None:
            return self._auth_env_cache
        args = ["databricks", "auth", "env", "-o", "json"]
        if self._config.profile:
            args.extend(["--profile", self._config.profile])
        result = subprocess.run(args, check=False, capture_output=True, text=True)
        if result.returncode != 0:
            raise TelemetryQueryError(
                f"Could not resolve Databricks host via CLI auth env: {(result.stderr or result.stdout).strip()}"
            )
        env = (json.loads(result.stdout) or {}).get("env") or {}
        self._auth_env_cache = {str(key): str(value) for key, value in env.items()}
        return self._auth_env_cache

    @staticmethod
    def _oauth_token_endpoint(host: str) -> str:
        return f"{host.rstrip('/')}/oidc/v1/token"


class GrafanaClient:
    """Minimal Grafana client for datasource checks and dashboard creation."""

    def __init__(self, *, base_url: str, username: str, password: str):
        self._base_url = base_url.rstrip("/")
        self._auth_header = "Basic " + base64.b64encode(f"{username}:{password}".encode()).decode("ascii")

    @property
    def base_url(self) -> str:
        return self._base_url

    def datasource_uids(self) -> dict[str, str]:
        datasources = self._request_json("GET", "/api/datasources")
        result: dict[str, str] = {}
        for datasource in datasources:
            ds_type = str((datasource or {}).get("type") or "").strip()
            uid = str((datasource or {}).get("uid") or "").strip()
            if ds_type and uid:
                result.setdefault(ds_type, uid)
        return result

    def signal_summary(
        self,
        service_name: str,
        *,
        start_seconds: int,
        end_seconds: int,
        datasource_uids: Mapping[str, str] | None = None,
    ) -> GrafanaSignalSummary:
        datasource_uids = dict(datasource_uids or self.datasource_uids())
        loki_uid = datasource_uids.get("loki", "")
        tempo_uid = datasource_uids.get("tempo", "")
        prometheus_uid = datasource_uids.get("prometheus", "")

        logs = self._safe_signal_call(
            lambda: self._loki_lines(
                loki_uid,
                service_name=service_name,
                start_seconds=start_seconds,
                end_seconds=end_seconds,
            ),
            default=[],
        )
        traces = self._safe_signal_call(
            lambda: self._tempo_root_traces(
                tempo_uid,
                service_name=service_name,
                start_seconds=start_seconds,
                end_seconds=end_seconds,
            ),
            default=[],
        )
        metric_names = self._safe_signal_call(
            lambda: self._prom_metric_names(
                prometheus_uid,
                service_name=service_name,
                start_seconds=start_seconds,
                end_seconds=end_seconds,
            ),
            default=set(),
        )
        return GrafanaSignalSummary(
            log_count=len(logs),
            trace_count=len(traces),
            metric_series_count=len(metric_names),
            sample_log_message=logs[0] if logs else "",
            sample_trace_name=traces[0] if traces else "",
            sample_metric_name=next(iter(metric_names), ""),
        )

    def tempo_traces(
        self,
        service_name: str,
        *,
        start_seconds: int,
        end_seconds: int,
        datasource_uids: Mapping[str, str] | None = None,
    ) -> list[TempoTraceHit]:
        datasource_uids = dict(datasource_uids or self.datasource_uids())
        tempo_uid = datasource_uids.get("tempo", "")
        if not tempo_uid:
            return []
        start_seconds, end_seconds = _bounded_range(start_seconds, end_seconds, max_seconds=_TEMPO_MAX_RANGE_SECONDS)
        response = self._request_json(
            "GET",
            f"/api/datasources/proxy/uid/{tempo_uid}/api/search",
            params={
                "tags": f"service.name={service_name}",
                "start": str(start_seconds),
                "end": str(end_seconds),
                "limit": "20",
            },
        )
        hits: list[TempoTraceHit] = []
        for trace in response.get("traces") or []:
            trace_id = str(trace.get("traceID") or "").strip()
            if not trace_id:
                continue
            hits.append(
                TempoTraceHit(
                    trace_id=trace_id,
                    root_service_name=str(trace.get("rootServiceName") or "").strip(),
                    root_trace_name=str(trace.get("rootTraceName") or "").strip(),
                    start_time_unix_nano=int(str(trace.get("startTimeUnixNano") or "0") or 0),
                    duration_ms=int(trace.get("durationMs") or 0),
                )
            )
        return hits

    def loki_job_candidates(self, job_id: str, *, start_seconds: int, end_seconds: int) -> list[dict[str, Any]]:
        datasource_uids = self.datasource_uids()
        loki_uid = datasource_uids.get("loki", "")
        if not loki_uid:
            return []
        response = self._request_json(
            "GET",
            f"/api/datasources/proxy/uid/{loki_uid}/loki/api/v1/query_range",
            params={
                "query": f'{{databricks_job_id="{job_id}"}}',
                "start": str(start_seconds * 1_000_000_000),
                "end": str(end_seconds * 1_000_000_000),
                "limit": "200",
            },
        )
        grouped: dict[tuple[str, str], dict[str, Any]] = {}
        for stream in (((response.get("data") or {}).get("result")) or []):
            labels = stream.get("stream") or {}
            service_name = str(labels.get("service_name") or "").strip()
            run_id = str(labels.get("databricks_job_run_id") or "").strip()
            if not service_name:
                continue
            key = (service_name, run_id)
            entry = grouped.setdefault(
                key,
                {
                    "service_name": service_name,
                    "databricks_run_id": run_id or None,
                    "first_seen": None,
                    "last_seen": None,
                    "span_count": 0,
                    "trace_count": 0,
                    "log_count": 0,
                    "metric_count": 0,
                    "signal_count": 1,
                    "source": "grafana_loki",
                },
            )
            values = stream.get("values") or []
            entry["log_count"] += len(values)
            if values:
                first_ts = int(values[-1][0]) // 1_000_000_000
                last_ts = int(values[0][0]) // 1_000_000_000
                first_seen = datetime.fromtimestamp(first_ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")
                last_seen = datetime.fromtimestamp(last_ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")
                entry["first_seen"] = min(_iso_or_max(entry["first_seen"]), first_seen)
                entry["last_seen"] = max(_iso_or_min(entry["last_seen"]), last_seen)
        return sorted(
            grouped.values(),
            key=lambda candidate: (
                _timestamp_sort_key(candidate.get("last_seen")),
                int(candidate.get("log_count") or 0),
            ),
            reverse=True,
        )

    def prometheus_job_candidates(self, job_id: str, *, start_seconds: int, end_seconds: int) -> list[dict[str, Any]]:
        datasource_uids = self.datasource_uids()
        prometheus_uid = datasource_uids.get("prometheus", "")
        if not prometheus_uid:
            return []
        response = self._request_json(
            "GET",
            f"/api/datasources/proxy/uid/{prometheus_uid}/api/v1/series",
            params={
                "match[]": f'{{databricks_job_id="{job_id}"}}',
                "start": str(start_seconds),
                "end": str(end_seconds),
            },
        )
        grouped: dict[tuple[str, str], dict[str, Any]] = {}
        for series in response.get("data") or []:
            service_name = str((series or {}).get("service_name") or "").strip()
            run_id = str((series or {}).get("databricks_job_run_id") or "").strip()
            metric_name = str((series or {}).get("__name__") or "").strip()
            if not service_name:
                continue
            key = (service_name, run_id)
            entry = grouped.setdefault(
                key,
                {
                    "service_name": service_name,
                    "databricks_run_id": run_id or None,
                    "first_seen": datetime.fromtimestamp(start_seconds, tz=timezone.utc).isoformat().replace(
                        "+00:00", "Z"
                    ),
                    "last_seen": datetime.fromtimestamp(end_seconds, tz=timezone.utc).isoformat().replace(
                        "+00:00", "Z"
                    ),
                    "span_count": 0,
                    "trace_count": 0,
                    "log_count": 0,
                    "metric_count": 0,
                    "signal_count": 1,
                    "source": "grafana_prometheus",
                },
            )
            if metric_name:
                entry["metric_count"] += 1
        return sorted(
            grouped.values(),
            key=lambda candidate: (int(candidate.get("metric_count") or 0), candidate.get("service_name") or ""),
            reverse=True,
        )

    def ensure_dashboard(
        self,
        *,
        dashboard_uid: str = _DEFAULT_DASHBOARD_UID,
        title: str = _DEFAULT_DASHBOARD_TITLE,
        datasource_uids: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        datasource_uids = dict(datasource_uids or self.datasource_uids())
        dashboard = build_dashboard_model(
            datasource_uids=datasource_uids,
            dashboard_uid=dashboard_uid,
            title=title,
        )
        payload = {
            "dashboard": dashboard,
            "overwrite": True,
            "folderId": 0,
        }
        return self._request_json("POST", "/api/dashboards/db", payload)

    def _loki_lines(self, datasource_uid: str, *, service_name: str, start_seconds: int, end_seconds: int) -> list[str]:
        if not datasource_uid:
            return []
        response = self._request_json(
            "GET",
            f"/api/datasources/proxy/uid/{datasource_uid}/loki/api/v1/query_range",
            params={
                "query": f'{{service_name="{service_name}"}}',
                "start": str(start_seconds * 1_000_000_000),
                "end": str(end_seconds * 1_000_000_000),
                "limit": "20",
            },
        )
        result = (((response.get("data") or {}).get("result")) or [])
        return [str(entry[1]) for stream in result for entry in stream.get("values", [])]

    def _tempo_root_traces(
        self,
        datasource_uid: str,
        *,
        service_name: str,
        start_seconds: int,
        end_seconds: int,
    ) -> list[str]:
        if not datasource_uid:
            return []
        start_seconds, end_seconds = _bounded_range(start_seconds, end_seconds, max_seconds=_TEMPO_MAX_RANGE_SECONDS)
        response = self._request_json(
            "GET",
            f"/api/datasources/proxy/uid/{datasource_uid}/api/search",
            params={
                "tags": f"service.name={service_name}",
                "start": str(start_seconds),
                "end": str(end_seconds),
                "limit": "20",
            },
        )
        return [str(trace.get("rootTraceName") or "") for trace in response.get("traces", [])]

    def _prom_metric_names(
        self,
        datasource_uid: str,
        *,
        service_name: str,
        start_seconds: int,
        end_seconds: int,
    ) -> set[str]:
        if not datasource_uid:
            return set()
        lookback_seconds = max(end_seconds - start_seconds, 300)
        response = self._request_json(
            "GET",
            f"/api/datasources/proxy/uid/{datasource_uid}/api/v1/query",
            params={
                "query": (
                    f'count by (__name__) (last_over_time({{service_name="{service_name}"}}[{lookback_seconds}s]))'
                ),
                "time": str(end_seconds),
            },
        )
        result = (((response.get("data") or {}).get("result")) or [])
        return {str(((row.get("metric") or {}).get("__name__")) or "") for row in result if row.get("metric")}

    def _request_json(
        self,
        method: str,
        path: str,
        payload: Mapping[str, Any] | None = None,
        *,
        params: Mapping[str, Any] | None = None,
    ) -> Any:
        url = f"{self._base_url}{path}"
        if params:
            query = urllib.parse.urlencode({key: value for key, value in params.items() if value is not None})
            url = f"{url}?{query}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            url,
            data=data,
            headers={
                "Authorization": self._auth_header,
                "Content-Type": "application/json",
            },
            method=method,
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))

    @staticmethod
    def _safe_signal_call(fn, *, default):
        try:
            return fn()
        except urllib.error.HTTPError:
            return default


def select_best_candidate(
    candidates: Sequence[Mapping[str, Any]],
    summaries: Mapping[tuple[str, str], GrafanaSignalSummary],
) -> CandidateSelection | None:
    best: CandidateSelection | None = None
    for candidate in candidates:
        identity = candidate_identity(candidate)
        if not identity[0]:
            continue
        summary = summaries.get(identity)
        if summary is None:
            continue
        current = CandidateSelection(candidate=dict(candidate), signals=summary)
        if best is None or _candidate_sort_key(current) > _candidate_sort_key(best):
            best = current
    return best


def build_dashboard_model(
    *,
    datasource_uids: Mapping[str, str],
    dashboard_uid: str = _DEFAULT_DASHBOARD_UID,
    title: str = _DEFAULT_DASHBOARD_TITLE,
) -> dict[str, Any]:
    loki_uid = str(datasource_uids.get("loki") or "loki")
    tempo_uid = str(datasource_uids.get("tempo") or "tempo")
    prometheus_uid = str(datasource_uids.get("prometheus") or "prometheus")
    return {
        "uid": dashboard_uid,
        "title": title,
        "schemaVersion": 41,
        "version": 0,
        "editable": True,
        "refresh": "30s",
        "tags": ["pyspark-otel", "jobs"],
        "time": {"from": "now-24h", "to": "now"},
        "templating": {
            "list": [
                _textbox_variable("service_name", label="Service Name"),
                _textbox_variable("job_id", label="Databricks Job ID"),
                _textbox_variable("run_id", label="Databricks Run ID"),
            ]
        },
        "panels": [
            {
                "id": 1,
                "type": "text",
                "title": "Run Context",
                "gridPos": {"h": 5, "w": 24, "x": 0, "y": 0},
                "options": {
                    "mode": "markdown",
                    "content": (
                        "## Databricks Job\n"
                        "- Job ID: `${job_id}`\n"
                        "- Run ID: `${run_id}`\n"
                        "- Service: `${service_name}`\n\n"
                        "This dashboard filters by `service_name` and the URL time range."
                    ),
                },
            },
            {
                "id": 2,
                "type": "table",
                "title": "Tempo Traces",
                "gridPos": {"h": 10, "w": 24, "x": 0, "y": 5},
                "datasource": {"type": "tempo", "uid": tempo_uid},
                "targets": [
                    {
                        "refId": "A",
                        "datasource": {"type": "tempo", "uid": tempo_uid},
                        "queryType": "traceqlSearch",
                        "query": '{ resource.service.name = "$service_name" }',
                        "tableType": "traces",
                        "limit": 20,
                    }
                ],
                "options": {"showHeader": True},
            },
            {
                "id": 3,
                "type": "logs",
                "title": "Loki Logs",
                "gridPos": {"h": 10, "w": 24, "x": 0, "y": 15},
                "datasource": {"type": "loki", "uid": loki_uid},
                "targets": [
                    {
                        "refId": "A",
                        "datasource": {"type": "loki", "uid": loki_uid},
                        "expr": '{service_name="$service_name"}',
                        "queryType": "range",
                    }
                ],
                "options": {
                    "showLabels": True,
                    "showTime": True,
                    "sortOrder": "Descending",
                    "wrapLogMessage": True,
                    "prettifyLogMessage": False,
                    "enableLogDetails": True,
                    "dedupStrategy": "none",
                },
            },
            {
                "id": 4,
                "type": "table",
                "title": "Prometheus Metric Series",
                "gridPos": {"h": 10, "w": 24, "x": 0, "y": 25},
                "datasource": {"type": "prometheus", "uid": prometheus_uid},
                "targets": [
                    {
                        "refId": "A",
                        "datasource": {"type": "prometheus", "uid": prometheus_uid},
                        "expr": 'count by (__name__) (last_over_time({service_name="$service_name"}[$__range]))',
                        "format": "table",
                        "instant": True,
                        "range": False,
                    }
                ],
                "options": {"showHeader": True},
            },
        ],
    }


def build_dashboard_url(
    grafana_url: str,
    *,
    dashboard_uid: str,
    service_name: str,
    job_id: str,
    run_id: str = "",
    start_seconds: int,
    end_seconds: int,
) -> str:
    start_seconds, end_seconds = _bounded_range(start_seconds, end_seconds, max_seconds=_TEMPO_MAX_RANGE_SECONDS)
    params = {
        "orgId": 1,
        "from": str(start_seconds * 1000),
        "to": str(end_seconds * 1000),
        "var-service_name": service_name,
        "var-job_id": job_id,
    }
    if run_id:
        params["var-run_id"] = run_id
    return f"{grafana_url.rstrip('/')}/d/{dashboard_uid}?{urllib.parse.urlencode(params)}"


def build_trace_explore_url(
    grafana_url: str,
    *,
    trace_id: str,
    start_seconds: int,
    end_seconds: int,
) -> str:
    start_ms = start_seconds * 1000
    end_ms = end_seconds * 1000
    left = {
        "range": {"from": str(start_ms), "to": str(end_ms)},
        "datasource": "tempo",
        "queries": [
            {
                "query": trace_id,
                "queryType": "traceql",
            }
        ],
    }
    return (
        f"{grafana_url.rstrip('/')}/explore?orgId=1&left="
        f"{urllib.parse.quote(json.dumps(left, separators=(',', ':')))}"
    )


def candidate_time_window(candidate: Mapping[str, Any], *, pad_seconds: int = 300) -> tuple[int, int]:
    first_seen = _parse_timestamp(candidate.get("first_seen"))
    last_seen = _parse_timestamp(candidate.get("last_seen"))
    if first_seen is None and last_seen is None:
        end = int(datetime.now(timezone.utc).timestamp())
        return end - 3600, end
    if first_seen is None:
        first_seen = last_seen
    if last_seen is None:
        last_seen = first_seen
    assert first_seen is not None
    assert last_seen is not None
    start = int((first_seen - timedelta(seconds=pad_seconds)).timestamp())
    end = int((last_seen + timedelta(seconds=pad_seconds)).timestamp())
    if end <= start:
        end = start + max(pad_seconds * 2, 300)
    return start, end


def candidate_identity(candidate: Mapping[str, Any]) -> tuple[str, str]:
    return (
        str(candidate.get("service_name") or "").strip(),
        str(candidate.get("databricks_run_id") or "").strip(),
    )


def select_best_trace(traces: Sequence[TempoTraceHit]) -> TempoTraceHit | None:
    best: TempoTraceHit | None = None
    for trace in traces:
        if best is None or _trace_sort_key(trace) > _trace_sort_key(best):
            best = trace
    return best


def _textbox_variable(name: str, *, label: str) -> dict[str, Any]:
    return {
        "name": name,
        "label": label,
        "type": "textbox",
        "query": "",
        "hide": 0,
        "current": {"selected": False, "text": "", "value": ""},
        "options": [],
    }


def _candidate_sort_key(selection: CandidateSelection) -> tuple[int, int, int, int, int, int]:
    candidate = selection.candidate
    return (
        selection.signals.signal_count,
        selection.signals.trace_count,
        selection.signals.log_count,
        selection.signals.metric_series_count,
        int(candidate.get("signal_count") or 0),
        _timestamp_sort_key(candidate.get("last_seen")),
    )


def _timestamp_sort_key(value: Any) -> int:
    parsed = _parse_timestamp(value)
    return int(parsed.timestamp()) if parsed is not None else 0


def _parse_timestamp(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


def trace_time_window(trace: TempoTraceHit, *, pad_seconds: int = 300) -> tuple[int, int]:
    if trace.start_time_unix_nano > 0:
        start_seconds = max(0, trace.start_time_unix_nano // 1_000_000_000 - pad_seconds)
        end_seconds = start_seconds + max(int((trace.duration_ms + (pad_seconds * 2000)) / 1000), 300)
        return _bounded_range(start_seconds, end_seconds, max_seconds=_TEMPO_MAX_RANGE_SECONDS)
    end = int(datetime.now(timezone.utc).timestamp())
    return _bounded_range(end - 3600, end, max_seconds=_TEMPO_MAX_RANGE_SECONDS)


def _bounded_range(start_seconds: int, end_seconds: int, *, max_seconds: int) -> tuple[int, int]:
    if end_seconds <= start_seconds:
        return start_seconds, start_seconds + max(max_seconds // 10, 300)
    if end_seconds - start_seconds <= max_seconds:
        return start_seconds, end_seconds
    return end_seconds - max_seconds, end_seconds


def _trace_sort_key(trace: TempoTraceHit) -> tuple[int, int, int]:
    root_name = trace.root_trace_name.lower()
    return (
        _trace_name_priority(root_name),
        int(trace.duration_ms or 0),
        int(trace.start_time_unix_nano or 0),
    )


def _trace_name_priority(root_name: str) -> int:
    if root_name.startswith("e2e.") or root_name.startswith("python."):
        return 3
    if "sql.query" in root_name:
        return 2
    if "spark" in root_name:
        return 1
    return 0


def _iso_or_max(value: Any) -> str:
    text = str(value or "").strip()
    return text or "9999-12-31T23:59:59Z"


def _iso_or_min(value: Any) -> str:
    text = str(value or "").strip()
    return text or "1970-01-01T00:00:00Z"
