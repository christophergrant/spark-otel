"""Task and Databricks telemetry attributes for UDF spans."""

from __future__ import annotations

import os
import re
from typing import Any

from pyspark_otel._udf_context import _get_local_property, _safe_int

_JOB_CLUSTER_NAME_RE = re.compile(r"\bjob-(?P<job_id>\d+)-run-(?P<job_run_id>\d+)\b")

def _collect_task_attributes(tc: Any) -> dict[str, Any]:
    attrs: dict[str, Any] = {}
    if tc is None:
        return attrs

    method_map = {
        "partitionId": "spark.task.partition.id",
        "attemptNumber": "spark.task.attempt",
        "taskAttemptId": "spark.task.attempt.id",
        "stageId": "spark.stage.id",
    }
    for method_name, attr_key in method_map.items():
        method = getattr(tc, method_name, None)
        if callable(method):
            try:
                value = method()
            except Exception:
                value = None
            parsed = _safe_int(value)
            if parsed is not None:
                attrs[attr_key] = parsed
    return attrs


def _first_local_or_env(tc: Any, local_keys: tuple[str, ...], env_keys: tuple[str, ...]) -> str | None:
    for key in local_keys:
        value = _get_local_property(tc, key)
        if value:
            return value
    for key in env_keys:
        value = os.getenv(key)
        if value:
            return value
    return None


def _collect_databricks_attributes(tc: Any) -> dict[str, str]:
    sources = {
        "databricks.workspace.id": (
            (
                "spark.databricks.clusterUsageTags.orgId",
                "spark.databricks.workspace.id",
            ),
            ("DATABRICKS_WORKSPACE_ID", "DATABRICKS_ORG_ID"),
        ),
        "databricks.cluster.id": (
            (
                "spark.databricks.clusterUsageTags.clusterId",
                "spark.databricks.cluster.id",
            ),
            ("DATABRICKS_CLUSTER_ID",),
        ),
        "databricks.job.id": (
            (
                "spark.databricks.clusterUsageTags.jobId",
                "spark.databricks.job.id",
            ),
            ("DATABRICKS_JOB_ID",),
        ),
        "databricks.job.run.id": (
            (
                "spark.databricks.clusterUsageTags.jobRunId",
                "spark.databricks.clusterUsageTags.runId",
                "spark.databricks.job.runId",
                "spark.databricks.jobRunId",
            ),
            ("DATABRICKS_JOB_RUN_ID", "DATABRICKS_RUN_ID"),
        ),
        "databricks.job.run.task.id": (
            (
                "spark.databricks.clusterUsageTags.taskRunId",
                "spark.databricks.clusterUsageTags.jobRunTaskId",
                "spark.databricks.clusterUsageTags.runIdInJob",
                "spark.databricks.job.run.task.id",
                "spark.databricks.job.task.runId",
                "spark.databricks.task.runId",
                "spark.databricks.taskRunId",
            ),
            ("DATABRICKS_JOB_RUN_TASK_ID", "DATABRICKS_TASK_RUN_ID"),
        ),
        "databricks.job.task.key": (
            (
                "spark.databricks.clusterUsageTags.taskKey",
                "spark.databricks.clusterUsageTags.runName",
                "spark.databricks.job.taskKey",
                "spark.databricks.taskKey",
            ),
            ("DATABRICKS_TASK_KEY",),
        ),
    }

    attrs: dict[str, str] = {}
    for attr_key, (local_keys, env_keys) in sources.items():
        value = _first_local_or_env(tc, local_keys, env_keys)
        if value:
            attrs[attr_key] = value
    if "databricks.job.run.id" not in attrs:
        cluster_name = _first_local_or_env(
            tc,
            (
                "spark.databricks.clusterUsageTags.clusterName",
                "spark.databricks.cluster.name",
            ),
            ("DATABRICKS_CLUSTER_NAME",),
        ) or ""
        expected_job_id = attrs.get("databricks.job.id", "")
        match = _JOB_CLUSTER_NAME_RE.search(cluster_name) if cluster_name and expected_job_id else None
        if match is not None and match.group("job_id") == expected_job_id:
            attrs["databricks.job.run.id"] = match.group("job_run_id")
    return attrs


def _udf_attributes(
    tc: Any,
    fn_name: str,
    udf_type: str,
    batch_size: int | None,
) -> dict[str, Any]:
    attrs: dict[str, Any] = {
        "spark.udf.name": fn_name,
        "spark.udf.type": udf_type,
    }
    if batch_size is not None:
        attrs["spark.udf.batch.size"] = batch_size

    attrs.update(_collect_task_attributes(tc))
    attrs.update(_collect_databricks_attributes(tc))
    return attrs


def _record_span_error(span: Any, exc: Exception) -> None:
    try:
        from opentelemetry.trace import Status, StatusCode

        span.record_exception(exc)
        span.set_status(Status(StatusCode.ERROR, str(exc)))
    except Exception:
        # Never fail user UDF execution because telemetry reporting failed.
        pass
