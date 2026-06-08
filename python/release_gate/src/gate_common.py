# Databricks notebook source
"""Shared helpers for the serverless release-gate tasks."""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

_TRUTHY = {"1", "true", "yes", "on", "y"}
_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_]+$")
_FULL_TABLE_RE = re.compile(r"^[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+){2}$")


@dataclass(frozen=True)
class GateConfig:
    catalog: str
    schema: str
    traces_table: str
    logs_table: str
    metrics_table: str
    release_id: str
    verify_timeout_seconds: float = 120.0
    verify_poll_seconds: float = 2.0
    fail_fast_max_seconds: float = 20.0
    cleanup_on_success: bool = False
    external_endpoint: str = ""
    external_protocol: str = "http/protobuf"
    cloudwatch_service_credential: str = ""
    cloudwatch_region: str = "us-west-2"
    cloudwatch_log_group: str = "/databricks/pyspark-otel/aws-sandbox"
    cloudwatch_log_stream: str = ""

    def __post_init__(self) -> None:
        for name, value in (
            ("catalog", self.catalog),
            ("schema", self.schema),
            ("traces_table", self.traces_table),
            ("logs_table", self.logs_table),
            ("metrics_table", self.metrics_table),
        ):
            if not _IDENTIFIER_RE.fullmatch(value):
                raise ValueError(f"Invalid {name}: {value!r}")
        if not self.release_id:
            raise ValueError("release_id is required")
        if self.verify_timeout_seconds <= 0:
            raise ValueError("verify_timeout_seconds must be > 0")
        if self.verify_poll_seconds <= 0:
            raise ValueError("verify_poll_seconds must be > 0")
        if self.fail_fast_max_seconds <= 0:
            raise ValueError("fail_fast_max_seconds must be > 0")

    def full_table_name(self, signal: str) -> str:
        table = {
            "traces": self.traces_table,
            "logs": self.logs_table,
            "metrics": self.metrics_table,
        }[signal]
        return f"{self.catalog}.{self.schema}.{table}"

    def service_name(self, task_name: str) -> str:
        return f"pyspark-otel-release-gate-{task_name}-{self.release_id}"


@dataclass(frozen=True)
class GateMarkers:
    task_name: str
    service_name: str
    trace_name: str
    spark_trace_name: str
    log_message: str
    logger_name: str
    counter_name: str
    counter_display_name: str


def _to_bool(value: str | bool) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in _TRUTHY


def _dbutils_parameter_map(dbutils) -> dict[str, str]:
    values: dict[str, str] = {}
    if dbutils is None:
        return values
    try:
        for name in (
            "catalog",
            "schema",
            "traces_table",
            "logs_table",
            "metrics_table",
            "release_id",
            "verify_timeout_seconds",
            "verify_poll_seconds",
            "fail_fast_max_seconds",
            "cleanup_on_success",
            "external_endpoint",
            "external_protocol",
            "cloudwatch_service_credential",
            "cloudwatch_region",
            "cloudwatch_log_group",
            "cloudwatch_log_stream",
        ):
            try:
                values[name] = str(dbutils.widgets.get(name))
            except Exception:
                continue
    except Exception:
        return {}
    return values


def config_from_mapping(parameters: Mapping[str, str] | None = None) -> GateConfig:
    values = dict(parameters or {})
    release_id = str(values.get("release_id") or f"manual_{int(time.time())}")
    cloudwatch_log_stream = str(values.get("cloudwatch_log_stream") or f"release-gate-{release_id}")
    return GateConfig(
        catalog=str(values.get("catalog") or "main"),
        schema=str(values.get("schema") or "otel_release_gate"),
        traces_table=str(values.get("traces_table") or "otel_spans_release_gate_v2"),
        logs_table=str(values.get("logs_table") or "otel_logs_release_gate_v2"),
        metrics_table=str(values.get("metrics_table") or "otel_metrics_release_gate_v2"),
        release_id=release_id,
        verify_timeout_seconds=float(values.get("verify_timeout_seconds") or 120),
        verify_poll_seconds=float(values.get("verify_poll_seconds") or 2),
        fail_fast_max_seconds=float(values.get("fail_fast_max_seconds") or 20),
        cleanup_on_success=_to_bool(str(values.get("cleanup_on_success") or "false")),
        external_endpoint=str(values.get("external_endpoint") or "").strip(),
        external_protocol=str(values.get("external_protocol") or "http/protobuf").strip() or "http/protobuf",
        cloudwatch_service_credential=str(values.get("cloudwatch_service_credential") or "").strip(),
        cloudwatch_region=str(values.get("cloudwatch_region") or "us-west-2").strip() or "us-west-2",
        cloudwatch_log_group=str(
            values.get("cloudwatch_log_group") or "/databricks/pyspark-otel/aws-sandbox"
        ).strip(),
        cloudwatch_log_stream=cloudwatch_log_stream.strip(),
    )


def get_spark_session(namespace: Mapping[str, Any] | None = None):
    """Return the Databricks notebook SparkSession, or create one for file execution."""
    if namespace is not None:
        existing = namespace.get("spark")
        if existing is not None:
            return existing

    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise RuntimeError("SparkSession is unavailable and no notebook global spark was provided") from exc

    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    return SparkSession.builder.getOrCreate()


def load_config(*, dbutils=None, environ: Mapping[str, str] | None = None) -> GateConfig:
    merged = dict(os.environ if environ is None else environ)
    merged.update(_dbutils_parameter_map(dbutils))
    return config_from_mapping(merged)


def build_markers(config: GateConfig, task_name: str) -> GateMarkers:
    release_slug = re.sub(r"[^A-Za-z0-9_]", "_", config.release_id).strip("_") or "release"
    counter_suffix = f"{task_name}_{release_slug}".lower()
    return GateMarkers(
        task_name=task_name,
        service_name=config.service_name(task_name),
        trace_name=f"release.gate.{task_name}.trace.{config.release_id}",
        spark_trace_name=f"release.gate.{task_name}.spark.{config.release_id}",
        log_message=f"release gate {task_name} log {config.release_id}",
        logger_name=f"pyspark.otel.release_gate.{task_name}",
        counter_name=f"release_gate_{counter_suffix}",
        counter_display_name=f"release.gate.{task_name}.counter",
    )


def ensure_schema_and_tables(spark, config: GateConfig) -> dict[str, str]:
    from pyspark_otel.tables import ensure_otel_tables

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.catalog}.{config.schema}")
    return ensure_otel_tables(
        spark,
        config.catalog,
        config.schema,
        traces_table=config.traces_table,
        logs_table=config.logs_table,
        metrics_table=config.metrics_table,
    )


def resolve_gate_endpoint(spark) -> str:
    from pyspark_otel.config import databricks_sdk_host, resolve_databricks_profile, workspace_to_otlp_endpoint

    workspace_host = ""
    for key in ("spark.databricks.workspaceUrl", "spark.databricks.workspace.url"):
        try:
            workspace_host = str(spark.conf.get(key) or "").strip()
        except Exception:
            workspace_host = ""
        if workspace_host:
            break

    if not workspace_host:
        workspace_host = str(os.getenv("DATABRICKS_HOST", "")).strip()

    if workspace_host:
        return workspace_to_otlp_endpoint(workspace_host)

    profile = resolve_databricks_profile(spark)
    if profile:
        host = databricks_sdk_host(profile)
        if host:
            return workspace_to_otlp_endpoint(host)

    return ""


def build_gate_otel_config(spark, config: GateConfig, *, service_name: str):
    from pyspark_otel.config import DatabricksTables, OtelConfig, resolve_databricks_profile
    from pyspark_otel.runtime_config import resolve_config

    endpoint = resolve_gate_endpoint(spark)
    if not endpoint:
        raise ValueError(
            "Could not derive Databricks OTLP endpoint from workspace runtime context. "
            "Expected spark.databricks.workspaceUrl or DATABRICKS_HOST."
        )

    base = OtelConfig(
        endpoint=endpoint,
        profile=resolve_databricks_profile(spark),
        service_name=service_name,
        tables=DatabricksTables.from_catalog_schema(
            config.catalog,
            config.schema,
            traces_table=config.traces_table,
            logs_table=config.logs_table,
            metrics_table=config.metrics_table,
        ),
    )
    return resolve_config(spark, config=base, create_tables=False)


def _call_with_optional_timeout(method, *args, timeout_millis: int = 10000, **kwargs):
    try:
        return method(*args, timeout_millis=timeout_millis, **kwargs)
    except TypeError:
        return method(*args, **kwargs)


def _export_success(result) -> bool:
    success = getattr(type(result), "SUCCESS", None)
    return success is None or result == success


class _FanoutMetricExporter:
    def __init__(self, *exporters):
        if not exporters:
            raise ValueError("At least one exporter is required")
        self._exporters = tuple(exporters)
        primary = self._exporters[0]
        self._preferred_temporality = getattr(primary, "_preferred_temporality", {})
        self._preferred_aggregation = getattr(primary, "_preferred_aggregation", {})

    def export(self, metrics_data, timeout_millis: float = 10000, **kwargs):
        first_result = None
        for exporter in self._exporters:
            result = _call_with_optional_timeout(
                exporter.export,
                metrics_data,
                timeout_millis=int(timeout_millis),
                **kwargs,
            )
            if first_result is None:
                first_result = result
            if not _export_success(result):
                return result
        return first_result

    def force_flush(self, timeout_millis: float = 10000):
        ok = True
        for exporter in self._exporters:
            method = getattr(exporter, "force_flush", None)
            if callable(method):
                ok = bool(_call_with_optional_timeout(method, timeout_millis=int(timeout_millis))) and ok
        return ok

    def shutdown(self, timeout_millis: float = 30000):
        ok = True
        for exporter in self._exporters:
            method = getattr(exporter, "shutdown", None)
            if callable(method):
                ok = bool(_call_with_optional_timeout(method, timeout_millis=int(timeout_millis))) and ok
        return ok


def _dedupe_non_null(*values):
    seen: set[int] = set()
    deduped = []
    for value in values:
        if value is None:
            continue
        ident = id(value)
        if ident in seen:
            continue
        seen.add(ident)
        deduped.append(value)
    return deduped


def _provider_marker_set(target, attr_name: str) -> set[tuple[str, str]]:
    existing = getattr(target, attr_name, None)
    if isinstance(existing, set):
        return existing
    marker_set: set[tuple[str, str]] = set()
    setattr(target, attr_name, marker_set)
    return marker_set


def _resolve_external_fanout_protocol(
    *,
    transport,
    external_endpoint: str,
    external_protocol: str,
) -> tuple[str, str | None]:
    from pyspark_otel._export_common import build_otlp_exporter

    requested_protocol = str(external_protocol or "").strip().lower() or "http/protobuf"
    protocol_candidates = [requested_protocol]
    if requested_protocol == "grpc":
        protocol_candidates.append("http/protobuf")

    last_error = None
    for candidate_protocol in protocol_candidates:
        try:
            for signal_name in ("traces", "logs", "metrics"):
                exporter, _ = build_otlp_exporter(
                    signal_name,
                    external_endpoint,
                    candidate_protocol,
                    {},
                    transport=transport,
                )
                shutdown = getattr(exporter, "shutdown", None)
                if callable(shutdown):
                    _call_with_optional_timeout(shutdown, timeout_millis=1000)
            if candidate_protocol == requested_protocol:
                return candidate_protocol, None
            return (
                candidate_protocol,
                f"Fell back from {requested_protocol} to {candidate_protocol} "
                "because the requested OTLP exporter modules were unavailable in the runtime.",
            )
        except (ImportError, ModuleNotFoundError) as exc:
            last_error = exc

    if last_error is not None:
        raise last_error
    raise RuntimeError("Could not initialize any external OTLP exporters")


def _build_external_exporter(signal_name: str, *, transport, external_endpoint: str, external_protocol: str):
    from pyspark_otel._export_common import build_otlp_exporter

    exporter, _ = build_otlp_exporter(
        signal_name,
        external_endpoint,
        external_protocol,
        {},
        transport=transport,
    )
    return exporter


def install_external_fanout(*, config, external_endpoint: str, external_protocol: str) -> dict[str, Any]:
    target_endpoint = str(external_endpoint or "").strip()
    requested_protocol = str(external_protocol or "").strip().lower() or "http/protobuf"
    if not target_endpoint:
        return {
            "enabled": False,
            "external_endpoint": "",
            "external_protocol_requested": requested_protocol,
            "external_protocol": "",
            "external_protocol_fallback_reason": None,
            "trace_provider_count": 0,
            "log_provider_count": 0,
            "metric_reader_count": 0,
        }

    from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    import pyspark_otel.log_export as log_export_mod
    import pyspark_otel.metric_export as metric_export_mod
    import pyspark_otel.trace_export as trace_export_mod

    resolved_protocol, fallback_reason = _resolve_external_fanout_protocol(
        transport=config.transport,
        external_endpoint=target_endpoint,
        external_protocol=requested_protocol,
    )

    trace_providers = _dedupe_non_null(getattr(trace_export_mod, "_tracer_provider", None))
    log_providers = _dedupe_non_null(getattr(log_export_mod, "_logger_provider", None))
    metric_providers = _dedupe_non_null(getattr(metric_export_mod, "_meter_provider", None))

    if not trace_providers:
        raise RuntimeError("Trace provider is not configured")
    if not log_providers:
        raise RuntimeError("Logger provider is not configured")
    if not metric_providers:
        raise RuntimeError("Meter provider is not configured")

    fanout_marker = (target_endpoint, resolved_protocol)
    attached_trace_providers = 0
    attached_log_providers = 0
    attached_metric_readers = 0

    for provider in trace_providers:
        installed = _provider_marker_set(provider, "_pyspark_otel_external_trace_fanout")
        if fanout_marker in installed:
            continue
        provider.add_span_processor(
            BatchSpanProcessor(
                _build_external_exporter(
                    "traces",
                    transport=config.transport,
                    external_endpoint=target_endpoint,
                    external_protocol=resolved_protocol,
                )
            )
        )
        installed.add(fanout_marker)
        attached_trace_providers += 1

    for provider in log_providers:
        installed = _provider_marker_set(provider, "_pyspark_otel_external_log_fanout")
        if fanout_marker in installed:
            continue
        provider.add_log_record_processor(
            BatchLogRecordProcessor(
                _build_external_exporter(
                    "logs",
                    transport=config.transport,
                    external_endpoint=target_endpoint,
                    external_protocol=resolved_protocol,
                )
            )
        )
        installed.add(fanout_marker)
        attached_log_providers += 1

    for provider in metric_providers:
        readers = tuple(getattr(getattr(provider, "_sdk_config", None), "metric_readers", ()) or ())
        for reader in readers:
            primary_exporter = getattr(reader, "_exporter", None)
            if primary_exporter is None:
                continue
            installed = _provider_marker_set(reader, "_pyspark_otel_external_metric_fanout")
            if fanout_marker in installed:
                continue
            reader._exporter = _FanoutMetricExporter(
                primary_exporter,
                _build_external_exporter(
                    "metrics",
                    transport=config.transport,
                    external_endpoint=target_endpoint,
                    external_protocol=resolved_protocol,
                ),
            )
            installed.add(fanout_marker)
            attached_metric_readers += 1

    return {
        "enabled": True,
        "external_endpoint": target_endpoint,
        "external_protocol_requested": requested_protocol,
        "external_protocol": resolved_protocol,
        "external_protocol_fallback_reason": fallback_reason,
        "trace_provider_count": attached_trace_providers,
        "log_provider_count": attached_log_providers,
        "metric_reader_count": attached_metric_readers,
    }


def build_runtime_probe(spark, *, dbutils=None) -> dict[str, Any]:
    from pyspark_otel._resource_detector import _context_json_payload, _context_value, _payload_value
    from pyspark_otel.resource import DatabricksResourceDetector

    conf_keys = (
        "spark.databricks.clusterUsageTags.jobId",
        "spark.databricks.clusterUsageTags.jobRunId",
        "spark.databricks.clusterUsageTags.runId",
        "spark.databricks.clusterUsageTags.taskRunId",
        "spark.databricks.clusterUsageTags.jobRunTaskId",
        "spark.databricks.clusterUsageTags.runIdInJob",
        "spark.databricks.clusterUsageTags.taskKey",
        "spark.databricks.clusterUsageTags.clusterSource",
    )
    env_keys = (
        "DATABRICKS_JOB_ID",
        "DATABRICKS_JOB_RUN_ID",
        "DATABRICKS_RUN_ID",
        "DATABRICKS_JOB_RUN_TASK_ID",
        "DATABRICKS_TASK_RUN_ID",
        "DATABRICKS_TASK_KEY",
        "DATABRICKS_IDEMPOTENCY_TOKEN",
    )
    payload_tag_keys = (
        "jobId",
        "jobRunId",
        "runId",
        "multitaskParentRunId",
        "parentRunId",
        "idInJob",
        "jobRunAttempt",
        "jobRunOriginalAttempt",
        "taskKey",
        "jobClusterType",
        "clusterSource",
    )
    payload_root_keys = (
        "jobId",
        "currentRunId",
        "rootRunId",
        "taskKey",
        "clusterId",
        "clusterName",
        "orgId",
    )
    payload_attribute_keys = (
        "jobId",
        "jobRunId",
        "runId",
        "multitaskParentRunId",
        "parentRunId",
        "currentRunId",
        "rootRunId",
        "idInJob",
        "jobRunAttempt",
        "jobRunOriginalAttempt",
        "taskKey",
        "jobClusterType",
        "clusterSource",
    )
    context_method_keys = (
        "jobId",
        "currentRunId",
        "rootRunId",
        "notebookId",
        "notebookPath",
        "userName",
    )

    conf_values: dict[str, str] = {}
    for key in conf_keys:
        try:
            value = str(spark.conf.get(key) or "").strip()
        except Exception:
            value = ""
        if value:
            conf_values[key] = value

    env_values = {
        key: value
        for key in env_keys
        if (value := str(os.getenv(key, "")).strip())
    }

    payload: dict[str, Any] = {}
    context_values: dict[str, str] = {}
    payload_values: dict[str, str] = {}
    ctx = None
    if dbutils is not None:
        try:
            ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
        except Exception:
            ctx = None

    if ctx is not None:
        payload = _context_json_payload(ctx)
        for key in context_method_keys:
            value = _context_value(ctx, key)
            if value:
                context_values[key] = value
        for key in payload_tag_keys:
            value = _payload_value(payload, ("tags", key))
            if value:
                payload_values[f"tags.{key}"] = value
        for key in payload_root_keys:
            value = _payload_value(payload, (key, "id"), (key,))
            if value:
                payload_values[key] = value
        for key in payload_attribute_keys:
            value = _payload_value(payload, ("attributes", key, "id"), ("attributes", key))
            if value:
                payload_values[f"attributes.{key}"] = value

    return {
        "detected_attrs": DatabricksResourceDetector(spark).detect_attributes(),
        "spark_conf": conf_values,
        "env": env_values,
        "context_methods": context_values,
        "payload_values": payload_values,
        "payload_top_level_keys": sorted(str(key) for key in payload.keys()),
        "payload_tag_keys": sorted(str(key) for key in (payload.get("tags") or {}).keys()),
        "context_available": ctx is not None,
        "payload_available": bool(payload),
    }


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


def force_flush_all() -> None:
    for module_name, attr_name in (
        ("pyspark_otel.trace_export", "_tracer_provider"),
        ("pyspark_otel.log_export", "_logger_provider"),
        ("pyspark_otel.metric_export", "_meter_provider"),
    ):
        try:
            module = __import__(module_name, fromlist=[attr_name])
            _force_flush(getattr(module, attr_name, None))
        except Exception:
            continue


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def sql_timestamp_literal(timestamp_seconds: float) -> str:
    formatted = datetime.fromtimestamp(timestamp_seconds, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
    return f"TIMESTAMP '{formatted}'"


def _resource_attr_expr(attribute_name: str) -> str:
    return _variant_attr_expr("resource.attributes", attribute_name)


def _variant_attr_expr(column: str, attribute_name: str, value_type: str = "STRING") -> str:
    if not re.fullmatch(r"^[A-Za-z0-9_.-]+$", attribute_name):
        raise ValueError(f"Unsupported attribute name: {attribute_name!r}")
    if not re.fullmatch(r"^[A-Z]+$", value_type):
        raise ValueError(f"Unsupported variant value type: {value_type!r}")
    return f"variant_get({column}, '$[\"{attribute_name}\"]', '{value_type}')"


def _non_empty_expr(column: str) -> str:
    return f"{column} IS NOT NULL AND {column} <> ''"


def _rows_count_query(
    *,
    table: str,
    service_name: str,
    predicate_sql: str,
    start_time_seconds: float | None,
) -> str:
    if not _FULL_TABLE_RE.fullmatch(table):
        raise ValueError(f"Unsupported table name: {table!r}")
    filters = [f"service_name = {sql_literal(service_name)}", f"({predicate_sql})"]
    if start_time_seconds is not None:
        filters.append(f"time >= {sql_timestamp_literal(start_time_seconds)}")
    return f"SELECT COUNT(*) AS rows FROM {table} WHERE " + " AND ".join(filters)


def scalar_count(
    spark,
    *,
    table: str,
    service_name: str,
    predicate_sql: str,
    start_time_seconds: float | None = None,
) -> int:
    query = _rows_count_query(
        table=table,
        service_name=service_name,
        predicate_sql=predicate_sql,
        start_time_seconds=start_time_seconds,
    )
    row = spark.sql(query).collect()[0]
    if hasattr(row, "asDict"):
        return int(row.asDict().get("rows", 0))
    return int(row["rows"])


def wait_for_count(
    spark,
    *,
    table: str,
    service_name: str,
    predicate_sql: str,
    timeout_seconds: float,
    poll_seconds: float,
    start_time_seconds: float | None = None,
    description: str = "telemetry marker",
) -> int:
    deadline = time.monotonic() + timeout_seconds
    last_value = 0
    while time.monotonic() < deadline:
        last_value = scalar_count(
            spark,
            table=table,
            service_name=service_name,
            predicate_sql=predicate_sql,
            start_time_seconds=start_time_seconds,
        )
        if last_value > 0:
            return last_value
        time.sleep(poll_seconds)
    raise AssertionError(
        f"{description} did not persist within {timeout_seconds:.0f}s. "
        f"table={table} service_name={service_name} last_count={last_value}"
    )


def assert_markers_persisted(
    spark,
    config: GateConfig,
    markers: GateMarkers,
    *,
    start_time_seconds: float | None,
    require_serverless_resource: bool = False,
    require_job_metadata: bool = False,
) -> dict[str, int]:
    trace_ids_present = f"{_non_empty_expr('trace_id')} AND {_non_empty_expr('span_id')}"
    marker_trace_predicate = f"name = {sql_literal(markers.trace_name)} AND {trace_ids_present}"
    spark_trace_predicate = f"name = {sql_literal(markers.spark_trace_name)} AND {trace_ids_present}"
    log_marker_predicate = (
        f"CAST(body AS STRING) LIKE {sql_literal('%' + markers.log_message + '%')} "
        f"AND {trace_ids_present}"
    )
    metric_marker_predicate = f"name = {sql_literal(markers.counter_name)} AND `sum`.value >= 1"

    counts = {
        "traces": wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=markers.service_name,
            predicate_sql=marker_trace_predicate,
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} trace marker",
        ),
        "spark_traces": wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=markers.service_name,
            predicate_sql=spark_trace_predicate,
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} traced_spark marker",
        ),
        "logs": wait_for_count(
            spark,
            table=config.full_table_name("logs"),
            service_name=markers.service_name,
            predicate_sql=log_marker_predicate,
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} log marker",
        ),
        "metrics": wait_for_count(
            spark,
            table=config.full_table_name("metrics"),
            service_name=markers.service_name,
            predicate_sql=metric_marker_predicate,
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} metric marker",
        ),
    }

    if require_serverless_resource:
        counts["serverless_resource_rows"] = wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=markers.service_name,
            predicate_sql=(
                f"{marker_trace_predicate} "
                f"AND {_resource_attr_expr('databricks.compute.type')} = 'serverless'"
            ),
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} serverless resource marker",
        )

    if require_job_metadata:
        counts["job_resource_rows"] = wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=markers.service_name,
            predicate_sql=(
                f"{marker_trace_predicate} "
                f"AND {_resource_attr_expr('databricks.job.id')} IS NOT NULL"
            ),
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} Databricks job marker",
        )
        counts["job_run_resource_rows"] = wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=markers.service_name,
            predicate_sql=(
                f"{marker_trace_predicate} "
                f"AND {_resource_attr_expr('databricks.job.run.id')} IS NOT NULL"
            ),
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} Databricks job run marker",
        )

    return counts


def assert_sdp_markers_persisted(
    spark,
    config: GateConfig,
    markers: GateMarkers,
    *,
    update_id: str,
    flow_name: str,
    pipeline_id: str = "",
    start_time_seconds: float | None,
    require_serverless_resource: bool = False,
) -> dict[str, int]:
    if not update_id:
        raise ValueError("update_id is required")
    if not flow_name:
        raise ValueError("flow_name is required")

    trace_ids_present = f"{_non_empty_expr('trace_id')} AND {_non_empty_expr('span_id')}"
    update_id_expr = _variant_attr_expr("attributes", "sdp.update.id")
    pipeline_id_expr = _variant_attr_expr("attributes", "sdp.pipeline.id")
    flow_name_expr = _variant_attr_expr("attributes", "sdp.flow.name")
    sum_flow_name_expr = _variant_attr_expr("`sum`.attributes", "sdp.flow.name")
    histogram_pipeline_id_expr = _variant_attr_expr("histogram.attributes", "sdp.pipeline.id")

    root_trace_filters = [
        "name = 'sdp.pipeline.update'",
        trace_ids_present,
        f"{update_id_expr} = {sql_literal(update_id)}",
    ]
    if pipeline_id:
        root_trace_filters.append(f"{pipeline_id_expr} = {sql_literal(pipeline_id)}")
    root_trace_predicate = " AND ".join(root_trace_filters)

    flow_trace_predicate = " AND ".join(
        (
            f"name = {sql_literal(f'sdp.flow.{flow_name}')}",
            trace_ids_present,
            f"{flow_name_expr} = {sql_literal(flow_name)}",
        )
    )
    log_predicate = " AND ".join(
        (
            f"CAST(body AS STRING) LIKE {sql_literal('%' + update_id + '%')}",
            f"{update_id_expr} = {sql_literal(update_id)}",
            f"{_variant_attr_expr('attributes', 'sdp.event.type')} = 'flow_progress'",
        )
    )
    output_rows_metric_predicate = " AND ".join(
        (
            "name = 'sdp.flow.output_rows'",
            "`sum`.value >= 1",
            f"{sum_flow_name_expr} = {sql_literal(flow_name)}",
        )
    )
    update_duration_metric_filters = [
        "name = 'sdp.pipeline.update_duration_ms'",
        "histogram.count >= 1",
    ]
    if pipeline_id:
        update_duration_metric_filters.append(f"{histogram_pipeline_id_expr} = {sql_literal(pipeline_id)}")
    update_duration_metric_predicate = " AND ".join(update_duration_metric_filters)

    counts = {
        "sdp_update_traces": wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=markers.service_name,
            predicate_sql=root_trace_predicate,
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} SDP update trace marker",
        ),
        "sdp_flow_traces": wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=markers.service_name,
            predicate_sql=flow_trace_predicate,
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} SDP flow trace marker",
        ),
        "sdp_event_logs": wait_for_count(
            spark,
            table=config.full_table_name("logs"),
            service_name=markers.service_name,
            predicate_sql=log_predicate,
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} SDP event log marker",
        ),
        "sdp_output_row_metrics": wait_for_count(
            spark,
            table=config.full_table_name("metrics"),
            service_name=markers.service_name,
            predicate_sql=output_rows_metric_predicate,
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} SDP output rows metric marker",
        ),
        "sdp_update_duration_metrics": wait_for_count(
            spark,
            table=config.full_table_name("metrics"),
            service_name=markers.service_name,
            predicate_sql=update_duration_metric_predicate,
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} SDP update duration metric marker",
        ),
    }

    if require_serverless_resource:
        counts["serverless_resource_rows"] = wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=markers.service_name,
            predicate_sql=(
                f"{root_trace_predicate} "
                f"AND {_resource_attr_expr('databricks.compute.type')} = 'serverless'"
            ),
            start_time_seconds=start_time_seconds,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{markers.task_name} serverless resource marker",
        )

    return counts


def drop_gate_schema(spark, config: GateConfig) -> None:
    spark.sql(f"DROP SCHEMA IF EXISTS {config.catalog}.{config.schema} CASCADE")


def emit_json_result(payload: dict[str, Any], *, dbutils=None) -> None:
    rendered = json.dumps(payload, sort_keys=True)
    if dbutils is not None:
        try:
            dbutils.notebook.exit(rendered)
            return
        except Exception:
            pass
    print(rendered)
