"""Live smoke tests for documented APIs against a real OTLP backend.

Set ``PYSPARK_OTEL_SMOKE_ENDPOINT`` or ``PYSPARK_OTEL_SMOKE_DATABRICKS_PROFILE``.
Databricks table verification also needs the three
``PYSPARK_OTEL_SMOKE_{TRACES,LOGS,METRICS}_TABLE`` variables.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import subprocess
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlencode, urlparse
from urllib.request import urlopen

import pytest
from opentelemetry import metrics, trace

from pyspark_otel.auto import instrument, uninstrument
from pyspark_otel.config import DatabricksTables, OtelAuthConfig, OtelConfig, parse_otlp_headers
from pyspark_otel.context import traced_spark
from pyspark_otel.log_export import configure_log_export, unconfigure_log_export
from pyspark_otel.metric_export import configure_metric_export, unconfigure_metric_export
from pyspark_otel.runtime_config import resolve_config
from pyspark_otel.streaming import instrument_streaming, uninstrument_streaming
from pyspark_otel.trace_export import configure_trace_export, unconfigure_trace_export
from pyspark_otel.udf import trace_headers, traced_apply_in_arrow, traced_map_in_pandas, traced_pandas_udf
from pyspark_otel.validation import validate_config

pytestmark = pytest.mark.integration

pyspark = pytest.importorskip("pyspark")

_SMOKE_ENDPOINT = os.getenv("PYSPARK_OTEL_SMOKE_ENDPOINT", "").strip()
_SMOKE_PROFILE = os.getenv("PYSPARK_OTEL_SMOKE_DATABRICKS_PROFILE", "").strip()
_SMOKE_GRAFANA_URL = os.getenv("PYSPARK_OTEL_SMOKE_GRAFANA_URL", "").strip().rstrip("/")
_SMOKE_WAREHOUSE_ID = os.getenv("PYSPARK_OTEL_SMOKE_WAREHOUSE_ID", "").strip()
_SMOKE_VERIFY_TIMEOUT_SECONDS = float(os.getenv("PYSPARK_OTEL_SMOKE_VERIFY_TIMEOUT_SECONDS", "60"))
_SMOKE_VERIFY_POLL_SECONDS = float(os.getenv("PYSPARK_OTEL_SMOKE_VERIFY_POLL_SECONDS", "2"))
_SMOKE_RUN_ID = re.sub(r"[^A-Za-z0-9_]", "_", os.getenv("PYSPARK_OTEL_SMOKE_RUN_ID", "").strip()) or (
    f"run_{int(time.time())}_{os.getpid()}"
)
_UC_TABLE_RE = re.compile(r"^[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+){2}$")
if not _SMOKE_ENDPOINT and not _SMOKE_PROFILE:
    pytest.skip(
        "PYSPARK_OTEL_SMOKE_ENDPOINT or PYSPARK_OTEL_SMOKE_DATABRICKS_PROFILE must be set",
        allow_module_level=True,
    )


@dataclass(frozen=True)
class SmokeMarkers:
    run_id: str
    trace_name: str
    spark_trace_name: str
    log_message: str
    counter_name: str
    logger_name: str
    query_name: str

    @property
    def streaming_trace_name(self) -> str:
        return f"streaming.batch.{self.query_name}"


def _smoke_tables() -> DatabricksTables:
    return DatabricksTables(
        traces=os.getenv("PYSPARK_OTEL_SMOKE_TRACES_TABLE", "").strip(),
        logs=os.getenv("PYSPARK_OTEL_SMOKE_LOGS_TABLE", "").strip(),
        metrics=os.getenv("PYSPARK_OTEL_SMOKE_METRICS_TABLE", "").strip(),
    )


def _smoke_auth() -> OtelAuthConfig:
    return OtelAuthConfig(
        mode=os.getenv("PYSPARK_OTEL_SMOKE_AUTH_MODE", "").strip(),
        client_id=os.getenv("PYSPARK_OTEL_SMOKE_AUTH_CLIENT_ID", "").strip(),
        client_secret=os.getenv("PYSPARK_OTEL_SMOKE_AUTH_CLIENT_SECRET", "").strip(),
        token=os.getenv("PYSPARK_OTEL_SMOKE_AUTH_TOKEN", "").strip(),
        token_url=os.getenv("PYSPARK_OTEL_SMOKE_AUTH_TOKEN_URL", "").strip(),
        scopes=os.getenv("PYSPARK_OTEL_SMOKE_AUTH_SCOPES", "").strip(),
        basic_username=os.getenv("PYSPARK_OTEL_SMOKE_AUTH_BASIC_USERNAME", "").strip(),
        basic_password=os.getenv("PYSPARK_OTEL_SMOKE_AUTH_BASIC_PASSWORD", "").strip(),
        headers=parse_otlp_headers(os.getenv("PYSPARK_OTEL_SMOKE_AUTH_HEADERS", "")),
    )


def _smoke_config() -> OtelConfig:
    return OtelConfig(
        endpoint=_SMOKE_ENDPOINT,
        profile=_SMOKE_PROFILE,
        protocol=os.getenv("PYSPARK_OTEL_SMOKE_PROTOCOL", "").strip(),
        service_name=os.getenv("PYSPARK_OTEL_SMOKE_SERVICE_NAME", "pyspark-otel-doc-smoke"),
        headers=parse_otlp_headers(os.getenv("PYSPARK_OTEL_SMOKE_HEADERS", "")),
        tables=_smoke_tables(),
        auth=_smoke_auth(),
    )


def _force_flush(provider) -> None:
    if provider is None:
        return
    force_flush = getattr(provider, "force_flush", None)
    if not callable(force_flush):
        return
    try:
        force_flush(timeout_millis=5000)
    except TypeError:
        force_flush()


def _force_connect_flush() -> None:
    import pyspark_otel.log_export as log_export_mod
    import pyspark_otel.metric_export as metric_export_mod
    import pyspark_otel.trace_export as trace_export_mod

    for provider in (
        trace_export_mod._tracer_provider,
        log_export_mod._logger_provider,
        metric_export_mod._meter_provider,
    ):
        _force_flush(provider)


@contextmanager
def _configured(configure, unconfigure, *args, **kwargs):
    handle = configure(*args, **kwargs)
    try:
        yield handle
    finally:
        unconfigure()


def _endpoint_host(endpoint: str) -> str:
    value = endpoint.strip()
    if not value:
        return ""
    parsed = urlparse(value if "://" in value else f"http://{value}")
    return parsed.hostname or ""


def _grafana_base_url(config: OtelConfig) -> str:
    if _SMOKE_GRAFANA_URL:
        return _SMOKE_GRAFANA_URL
    host = _endpoint_host(config.endpoint)
    if not host:
        return ""
    return f"http://{host}:3000"


def _url_json(url: str, *, params: dict[str, Any] | None = None, timeout: int = 15) -> Any:
    target = url
    if params:
        target = f"{url}?{urlencode(params, doseq=True)}"
    with urlopen(target, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def _await_eventual(
    description: str,
    probe: Callable[[], Any],
    *,
    timeout_seconds: float = _SMOKE_VERIFY_TIMEOUT_SECONDS,
    poll_seconds: float = _SMOKE_VERIFY_POLL_SECONDS,
) -> Any:
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    last_value: Any = None
    while time.monotonic() < deadline:
        try:
            value = probe()
            if value:
                return value
            last_value = value
            last_error = None
        except Exception as exc:  # pragma: no cover - live-only defensive branch
            last_error = exc
        time.sleep(poll_seconds)
    if last_error is not None:
        raise AssertionError(
            f"{description} did not appear within {timeout_seconds:.0f}s. Last error: {last_error}"
        ) from last_error
    raise AssertionError(f"{description} did not appear within {timeout_seconds:.0f}s. Last value: {last_value!r}")


def _await_streaming_progress(query, *, description: str) -> dict[str, Any]:
    def _probe() -> dict[str, Any] | None:
        progress = query.lastProgress
        if progress:
            return progress
        recent = query.recentProgress
        if recent:
            return recent[-1]
        return None

    return _await_eventual(
        description,
        _probe,
        timeout_seconds=min(_SMOKE_VERIFY_TIMEOUT_SECONDS, 30),
        poll_seconds=0.3,
    )


def _sanitize_sql_identifier(table: str) -> str:
    if not _UC_TABLE_RE.fullmatch(table):
        raise ValueError(f"Unsupported table name for smoke verification: {table!r}")
    return table


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_timestamp_literal(timestamp_seconds: float) -> str:
    formatted = datetime.fromtimestamp(timestamp_seconds, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
    return f"TIMESTAMP '{formatted}'"


def _is_v2_table(table: str) -> bool:
    return table.lower().endswith("_v2")


def _table_service_expr(table: str) -> str:
    if _is_v2_table(table):
        return "service_name"
    return "variant_get(parse_json(to_json(resource.attributes)), '$[\"service.name\"]', 'STRING')"


def _table_time_expr(signal: str, table: str) -> str:
    if _is_v2_table(table):
        return "time"
    if signal == "traces":
        return "timestamp_micros(CAST(start_time_unix_nano / 1000 AS BIGINT))"
    if signal == "logs":
        return "timestamp_micros(CAST(time_unix_nano / 1000 AS BIGINT))"
    if signal == "metrics":
        return (
            "timestamp_micros(CAST(COALESCE("
            "gauge.time_unix_nano, "
            "sum.time_unix_nano, "
            "histogram.time_unix_nano, "
            "exponential_histogram.time_unix_nano, "
            "summary.time_unix_nano"
            ") / 1000 AS BIGINT))"
        )
    raise ValueError(f"Unsupported signal: {signal}")


def _run_databricks_cli(args: list[str]) -> dict[str, Any]:
    cli = shutil.which("databricks")
    if not cli:
        raise RuntimeError("The databricks CLI is required for Databricks smoke verification")
    result = subprocess.run(
        [cli, *args],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        stderr = result.stderr.strip()
        stdout = result.stdout.strip()
        raise RuntimeError(f"databricks {' '.join(args)} failed: {stderr or stdout or 'unknown error'}")
    return json.loads(result.stdout or "{}")


def _assert_databricks_profile_valid(profile: str) -> None:
    response = _run_databricks_cli(["auth", "profiles", "-o", "json"])
    for entry in response.get("profiles", []):
        if str(entry.get("name") or "").strip() != profile:
            continue
        if entry.get("valid") is True:
            return
        host = str(entry.get("host") or "").strip()
        hint = f" Run `databricks auth login {host} --profile {profile}`." if host else ""
        raise AssertionError(
            f"Databricks smoke profile {profile!r} is configured but not valid.{hint}"
        )
    raise AssertionError(
        f"Databricks smoke profile {profile!r} was not found. "
        f"Run `databricks auth login --profile {profile}` first."
    )


_PROFILE_SETUP_ERROR: Exception | None = None
if _SMOKE_PROFILE:
    try:
        _assert_databricks_profile_valid(_SMOKE_PROFILE)
    except Exception as exc:  # pragma: no cover - live-only setup branch
        _PROFILE_SETUP_ERROR = exc


def _discover_databricks_warehouse(profile: str) -> str:
    if _SMOKE_WAREHOUSE_ID:
        return _SMOKE_WAREHOUSE_ID
    warehouses = _run_databricks_cli(["warehouses", "list", "--profile", profile, "-o", "json"])
    for preferred_state in ("RUNNING", "STARTING"):
        for warehouse in warehouses:
            if (warehouse.get("state") or "").upper() == preferred_state:
                return str(warehouse["id"])
    raise RuntimeError(
        "No running warehouse was found for smoke verification. "
        "Set PYSPARK_OTEL_SMOKE_WAREHOUSE_ID to a usable warehouse."
    )


def _execute_databricks_statement(profile: str, warehouse_id: str, statement: str) -> dict[str, Any]:
    payload = {
        "statement": statement,
        "warehouse_id": warehouse_id,
        "format": "JSON_ARRAY",
        "wait_timeout": "10s",
    }
    response = _run_databricks_cli(
        ["api", "post", "/api/2.0/sql/statements/", "--profile", profile, "--json", json.dumps(payload)]
    )
    status = (response.get("status") or {}).get("state") or response.get("state") or ""
    statement_id = response.get("statement_id", "")
    deadline = time.monotonic() + _SMOKE_VERIFY_TIMEOUT_SECONDS
    while status and status not in {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}:
        if not statement_id:
            raise RuntimeError(f"Databricks SQL statement is {status} but no statement_id was returned")
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Databricks SQL statement {statement_id} did not finish within the smoke timeout")
        time.sleep(_SMOKE_VERIFY_POLL_SECONDS)
        response = _run_databricks_cli(
            ["api", "get", f"/api/2.0/sql/statements/{statement_id}", "--profile", profile]
        )
        status = (response.get("status") or {}).get("state") or response.get("state") or ""
    if status != "SUCCEEDED":
        error = response.get("error") or {}
        raise RuntimeError(f"Databricks SQL statement failed: {error or response}")
    return response


def _databricks_scalar(profile: str, warehouse_id: str, statement: str) -> int:
    response = _execute_databricks_statement(profile, warehouse_id, statement)
    data = ((response.get("result") or {}).get("data_array") or [])
    if not data:
        return 0
    return int(data[0][0])


def _databricks_count_sql(
    *,
    table: str,
    signal: str,
    service_name: str,
    start_time_seconds: float,
    predicate_sql: str,
) -> str:
    table_name = _sanitize_sql_identifier(table)
    return (
        "SELECT COUNT(*) AS rows "
        f"FROM {table_name} "
        f"WHERE {_table_service_expr(table_name)} = {_sql_literal(service_name)} "
        f"AND {_table_time_expr(signal, table_name)} >= {_sql_timestamp_literal(start_time_seconds)} "
        f"AND ({predicate_sql})"
    )


def _grafana_datasource_ids(grafana_url: str) -> dict[str, int]:
    datasources = _url_json(f"{grafana_url}/api/datasources")
    ids: dict[str, int] = {}
    for datasource in datasources:
        ds_type = str(datasource.get("type") or "").strip()
        ds_id = datasource.get("id")
        if ds_type and isinstance(ds_id, int):
            ids.setdefault(ds_type, ds_id)
    return ids


def _grafana_loki_lines(grafana_url: str, datasource_id: int, *, service_name: str, needle: str) -> list[str]:
    end_seconds = int(time.time())
    start_seconds = end_seconds - max(int(_SMOKE_VERIFY_TIMEOUT_SECONDS) + 30, 300)
    response = _url_json(
        f"{grafana_url}/api/datasources/proxy/{datasource_id}/loki/api/v1/query_range",
        params={
            "query": f'{{service_name="{service_name}"}} |= "{needle}"',
            "start": f"{start_seconds}000000000",
            "end": f"{end_seconds}000000000",
            "limit": "20",
        },
    )
    results = (((response.get("data") or {}).get("result")) or [])
    return [entry[1] for result in results for entry in result.get("values", [])]


def _grafana_tempo_root_traces(grafana_url: str, datasource_id: int, *, service_name: str) -> list[str]:
    end_seconds = int(time.time())
    start_seconds = end_seconds - max(int(_SMOKE_VERIFY_TIMEOUT_SECONDS) + 30, 300)
    response = _url_json(
        f"{grafana_url}/api/datasources/proxy/{datasource_id}/api/search",
        params={
            "tags": f"service.name={service_name}",
            "start": str(start_seconds),
            "end": str(end_seconds),
            "limit": "50",
        },
    )
    return [str(trace_info.get("rootTraceName") or "") for trace_info in response.get("traces", [])]


def _grafana_prom_metric_names(grafana_url: str, datasource_id: int, *, service_name: str) -> set[str]:
    response = _url_json(
        f"{grafana_url}/api/datasources/proxy/{datasource_id}/api/v1/query",
        params={
            "query": f'count by (__name__) (last_over_time({{service_name="{service_name}"}}[24h]))',
        },
    )
    results = (((response.get("data") or {}).get("result")) or [])
    return {str((row.get("metric") or {}).get("__name__") or "") for row in results}


def _emit_trace_marker(spark, config: OtelConfig, span_name: str, *, scope: str) -> None:
    with _configured(configure_trace_export, unconfigure_trace_export, spark, config=config) as trace_handle:
        tracer = trace.get_tracer(scope)
        with tracer.start_as_current_span(span_name):
            pass

        import pyspark_otel.trace_export as trace_export_mod

        _force_flush(trace_export_mod._tracer_provider)
        assert trace_handle.config.endpoint == config.endpoint


def _emit_log_marker(spark, config: OtelConfig, *, logger_name: str, message: str) -> None:
    with _configured(
        configure_log_export,
        unconfigure_log_export,
        spark,
        config=config,
        logger_name=logger_name,
    ) as log_handle:
        logging.getLogger(logger_name).warning(message)

        import pyspark_otel.log_export as log_export_mod

        _force_flush(log_export_mod._logger_provider)
        assert log_handle.config.endpoint == config.endpoint


def _emit_metric_marker(
    spark,
    config: OtelConfig,
    counter_name: str,
    *,
    scope: str,
    attrs: dict[str, str] | None = None,
) -> None:
    with _configured(
        configure_metric_export,
        unconfigure_metric_export,
        spark,
        config=config,
        export_interval_millis=250,
    ) as metric_handle:
        meter = metrics.get_meter(scope)
        counter = meter.create_counter(counter_name)
        counter.add(1, attrs or {})
        time.sleep(0.3)

        import pyspark_otel.metric_export as metric_export_mod

        _force_flush(metric_export_mod._meter_provider)
        assert metric_handle.config.endpoint == config.endpoint


def _run_traced_spark_marker(spark, config: OtelConfig, trace_name: str) -> None:
    instrument(spark, config=config, create_spans=True)
    try:
        with traced_spark(spark, trace_name):
            spark.sql("SELECT 1 AS value").collect()
        _force_connect_flush()
    finally:
        uninstrument(spark)


def _run_streaming_marker(spark, config: OtelConfig, query_name: str) -> None:
    handle = instrument_streaming(spark, config=config, emit_logs=True, emit_spans=True, validation="off")
    query = None
    try:
        query = (
            spark.readStream.format("rate").option("rowsPerSecond", 1).load()
            .writeStream.format("memory").queryName(query_name).outputMode("append")
            .start()
        )
        _await_streaming_progress(query, description="streaming smoke progress")
        query.stop()
        query = None
        _force_connect_flush()
        assert handle.config.endpoint == config.endpoint
    finally:
        if query is not None:
            query.stop()
        uninstrument_streaming(spark)


def _emit_persistence_markers(spark, config: OtelConfig, markers: SmokeMarkers) -> None:
    marker_attrs = {"suite": "doc-smoke", "run_id": markers.run_id}
    _emit_trace_marker(spark, config, markers.trace_name, scope="pyspark.otel.doc.smoke.verify.trace")
    _emit_log_marker(spark, config, logger_name=markers.logger_name, message=markers.log_message)
    _emit_metric_marker(
        spark,
        config,
        markers.counter_name,
        scope="pyspark.otel.doc.smoke.verify.metric",
        attrs=marker_attrs,
    )
    _run_traced_spark_marker(spark, config, markers.spark_trace_name)
    _run_streaming_marker(spark, config, markers.query_name)


def _assert_databricks_backend_persistence(
    config: OtelConfig,
    markers: SmokeMarkers,
    start_time_seconds: float,
) -> None:
    profile = config.profile or _SMOKE_PROFILE
    if not profile:
        raise AssertionError("Databricks smoke verification requires a selected profile")
    if not (config.tables.traces and config.tables.logs and config.tables.metrics):
        raise AssertionError("Databricks smoke verification requires explicit traces, logs, and metrics tables")

    warehouse_id = _discover_databricks_warehouse(profile)
    service_name = config.service_name

    def wait_for_count(description: str, *, table: str, signal: str, predicate_sql: str) -> None:
        _await_eventual(
            description,
            lambda: _databricks_scalar(
                profile,
                warehouse_id,
                _databricks_count_sql(
                    table=table,
                    signal=signal,
                    service_name=service_name,
                    start_time_seconds=start_time_seconds,
                    predicate_sql=predicate_sql,
                ),
            ) > 0,
        )

    checks = [
        (
            "Databricks trace export marker",
            config.tables.traces,
            "traces",
            f"name = {_sql_literal(markers.trace_name)}",
        ),
        (
            "Databricks traced_spark marker",
            config.tables.traces,
            "traces",
            f"name = {_sql_literal(markers.spark_trace_name)}",
        ),
        (
            "Databricks streaming trace marker",
            config.tables.traces,
            "traces",
            f"name = {_sql_literal(markers.streaming_trace_name)}",
        ),
        (
            "Databricks log export marker",
            config.tables.logs,
            "logs",
            f"CAST(body AS STRING) LIKE {_sql_literal('%' + markers.log_message + '%')}",
        ),
        (
            "Databricks streaming log marker",
            config.tables.logs,
            "logs",
            "event_name = 'streaming.query.progress'",
        ),
        (
            "Databricks metric export marker",
            config.tables.metrics,
            "metrics",
            f"name = {_sql_literal(markers.counter_name)}",
        ),
        (
            "Databricks streaming metric marker",
            config.tables.metrics,
            "metrics",
            "name = 'spark.streaming.batch_duration'",
        ),
    ]
    for description, table, signal, predicate_sql in checks:
        wait_for_count(description, table=table, signal=signal, predicate_sql=predicate_sql)


def _assert_grafana_backend_persistence(config: OtelConfig, markers: SmokeMarkers) -> None:
    grafana_url = _grafana_base_url(config)
    if not grafana_url:
        raise AssertionError(
            "Grafana smoke verification requires a reachable Grafana URL. "
            "Set PYSPARK_OTEL_SMOKE_GRAFANA_URL for this backend."
        )
    datasource_ids = _grafana_datasource_ids(grafana_url)
    loki_id = datasource_ids.get("loki")
    tempo_id = datasource_ids.get("tempo")
    prometheus_id = datasource_ids.get("prometheus")
    if not (loki_id and tempo_id and prometheus_id):
        raise AssertionError(
            f"Expected Loki, Tempo, and Prometheus datasources at {grafana_url}, found {datasource_ids}"
        )

    service_name = config.service_name

    custom_log_lines = _await_eventual(
        "Grafana Loki log export marker",
        lambda: _grafana_loki_lines(grafana_url, loki_id, service_name=service_name, needle=markers.log_message),
    )
    assert any(markers.log_message in line for line in custom_log_lines)

    expected_trace_names = {
        markers.trace_name,
        markers.spark_trace_name,
        markers.streaming_trace_name,
    }
    root_trace_names = set(
        _await_eventual(
            "Grafana Tempo smoke traces",
            lambda: (
                traces
                if expected_trace_names.issubset(traces := set(
                    _grafana_tempo_root_traces(grafana_url, tempo_id, service_name=service_name)
                ))
                else []
            ),
        )
    )
    missing_traces = expected_trace_names.difference(root_trace_names)
    assert not missing_traces, (
        f"Missing Tempo traces for service {service_name!r}: {sorted(missing_traces)}. "
        f"Got {sorted(root_trace_names)}"
    )

    expected_metrics = {
        f"{markers.counter_name}_total",
    }
    metric_names = _await_eventual(
        "Grafana Prometheus smoke metrics",
        lambda: (
            names
            if expected_metrics.issubset(names := _grafana_prom_metric_names(
                grafana_url,
                prometheus_id,
                service_name=service_name,
            ))
            else set()
        ),
    )
    missing = expected_metrics.difference(metric_names)
    assert not missing, f"Missing Prometheus metrics for {service_name!r}: {sorted(missing)}"


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("python-doc-smoke")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module", autouse=True)
def _validate_smoke_environment():
    if _PROFILE_SETUP_ERROR is not None:
        pytest.fail(str(_PROFILE_SETUP_ERROR), pytrace=False)


@pytest.fixture(scope="module")
def smoke_markers() -> SmokeMarkers:
    return SmokeMarkers(
        run_id=_SMOKE_RUN_ID,
        trace_name=f"doc.smoke.trace.{_SMOKE_RUN_ID}",
        spark_trace_name="doc.smoke.spark",
        log_message=f"doc smoke log export {_SMOKE_RUN_ID}",
        counter_name=f"doc_smoke_counter_{_SMOKE_RUN_ID}",
        logger_name=f"pyspark.otel.doc.smoke.{_SMOKE_RUN_ID}",
        query_name=f"doc_smoke_stream_{_SMOKE_RUN_ID}",
    )


@pytest.fixture(scope="module")
def validated_smoke_config(spark):
    config = resolve_config(spark, config=_smoke_config(), create_tables=False)
    result = validate_config(spark, config=config)
    if not result.ok:
        pytest.fail(f"Live OTLP backend is not ready: {result}")
    return config


def test_validate_config_against_live_backend(spark):
    result = validate_config(spark, config=_smoke_config())
    assert result.ok, result


def test_configure_trace_export_smoke(spark, validated_smoke_config):
    _emit_trace_marker(spark, validated_smoke_config, "doc.smoke.trace", scope="pyspark.otel.doc.smoke")


def test_configure_log_export_smoke(spark, validated_smoke_config):
    _emit_log_marker(
        spark,
        validated_smoke_config,
        logger_name="pyspark.otel.doc.smoke",
        message="doc smoke log export",
    )


def test_configure_metric_export_smoke(spark, validated_smoke_config):
    _emit_metric_marker(
        spark,
        validated_smoke_config,
        "doc.smoke.counter",
        scope="pyspark.otel.doc.smoke",
        attrs={"suite": "doc-smoke"},
    )


def test_instrument_and_traced_spark_smoke(spark, validated_smoke_config):
    _run_traced_spark_marker(spark, validated_smoke_config, "doc.smoke.spark")


def test_instrument_streaming_smoke(spark, validated_smoke_config):
    _run_streaming_marker(spark, validated_smoke_config, "doc_smoke_stream")


def test_udf_api_smoke(spark, validated_smoke_config):
    pd = pytest.importorskip("pandas")
    pa = pytest.importorskip("pyarrow")
    expected_tp = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
    try:
        spark.sparkContext.setLocalProperty("traceparent", expected_tp)
        df = spark.createDataFrame([(1, 10), (1, 20), (2, 30)], ["id", "value"])

        @traced_pandas_udf("string", span_name="doc.smoke.pandas_udf")
        def tp_pandas_udf(col: pd.Series) -> pd.Series:
            return pd.Series([trace_headers().get("traceparent", "")] * len(col))

        assert expected_tp in {
            r["tp"]
            for r in df.select(tp_pandas_udf("value").alias("tp")).distinct().collect()
        }

        def map_batches_impl(iterator):
            for pdf in iterator:
                out = pdf.copy()
                out["tp"] = trace_headers().get("traceparent", "")
                yield out

        map_batches = traced_map_in_pandas(map_batches_impl, span_name="doc.smoke.map_in_pandas")
        assert expected_tp in {
            r["tp"]
            for r in df.mapInPandas(map_batches, schema="id long, value long, tp string")
            .select("tp")
            .distinct()
            .collect()
        }

        grouped = df.groupBy("id")
        if hasattr(grouped, "applyInArrow"):
            def apply_arrow_impl(batch: pa.Table) -> pa.Table:
                tp = trace_headers().get("traceparent", "")
                return batch.append_column("tp", pa.array([tp] * batch.num_rows, type=pa.string()))

            apply_arrow = traced_apply_in_arrow(
                apply_arrow_impl,
                span_name="doc.smoke.apply_in_arrow",
            )
            assert expected_tp in {
                r["tp"]
                for r in grouped.applyInArrow(apply_arrow, schema="id long, value long, tp string")
                .select("tp")
                .distinct()
                .collect()
            }
    finally:
        spark.sparkContext.setLocalProperty("traceparent", None)


def test_live_backend_persistence_smoke(spark, validated_smoke_config, smoke_markers):
    start_time_seconds = time.time()
    verification_config = replace(
        validated_smoke_config,
        service_name=f"{validated_smoke_config.service_name}-{smoke_markers.run_id}",
    )
    _emit_persistence_markers(spark, verification_config, smoke_markers)

    if verification_config.tables.traces and verification_config.profile:
        _assert_databricks_backend_persistence(verification_config, smoke_markers, start_time_seconds)
        return

    _assert_grafana_backend_persistence(verification_config, smoke_markers)
