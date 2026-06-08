"""Declarative Databricks resource detector lookup tables."""

from __future__ import annotations

import re

JOB_GROUP_RE = re.compile(r"(?:^|[_-])job-(?P<job_id>\d+)-run-(?P<task_run_id>\d+)(?:[_-]|$)")
JOB_CLUSTER_NAME_RE = re.compile(r"\bjob-(?P<job_id>\d+)-run-(?P<job_run_id>\d+)\b")

CONF_ATTR_MAP: dict[str, str] = {
    "spark.databricks.clusterUsageTags.orgId": "databricks.workspace.id",
    "spark.databricks.clusterUsageTags.clusterId": "databricks.cluster.id",
    "spark.databricks.clusterUsageTags.clusterName": "databricks.cluster.name",
    "spark.databricks.clusterUsageTags.sparkVersion": "databricks.runtime.version",
    "spark.databricks.clusterUsageTags.region": "cloud.region",
    "spark.databricks.clusterUsageTags.cloudProvider": "cloud.provider",
    "spark.databricks.clusterUsageTags.jobId": "databricks.job.id",
    "pipelines.id": "databricks.pipeline.id",
    "pipelines.catalog": "databricks.pipeline.catalog",
    "pipelines.schema": "databricks.pipeline.schema",
    "pipelines.target": "databricks.pipeline.target",
    "pipelines.channel": "databricks.pipeline.channel",
    "pipelines.pipelineType": "databricks.pipeline.type",
    "pipelines.dbrVersion": "databricks.runtime.version",
    "pipelines.cloud": "cloud.provider",
}

ENV_ATTR_MAP: dict[str, tuple[str, ...]] = {
    "databricks.workspace.id": ("DATABRICKS_WORKSPACE_ID", "DATABRICKS_ORG_ID"),
    "databricks.cluster.id": ("DATABRICKS_CLUSTER_ID",),
    "databricks.cluster.name": ("DATABRICKS_CLUSTER_NAME",),
    "databricks.job.id": ("DATABRICKS_JOB_ID",),
    "databricks.pipeline.update.id": ("DATABRICKS_PIPELINE_UPDATE_ID", "DLT_UPDATE_ID"),
    "databricks.mlflow.experiment.id": ("MLFLOW_EXPERIMENT_ID",),
    "databricks.mlflow.experiment.name": ("MLFLOW_EXPERIMENT_NAME",),
    "databricks.mlflow.run.id": ("MLFLOW_RUN_ID",),
    "databricks.mlflow.tracking.uri": ("MLFLOW_TRACKING_URI",),
    "databricks.git.url": ("DATABRICKS_GIT_URL",),
    "databricks.git.provider": ("DATABRICKS_GIT_PROVIDER",),
    "databricks.git.commit": ("DATABRICKS_GIT_COMMIT",),
    "databricks.git.branch": ("DATABRICKS_GIT_BRANCH",),
    "databricks.git.tag": ("DATABRICKS_GIT_TAG",),
    "databricks.git.reference": ("DATABRICKS_GIT_REFERENCE",),
    "databricks.git.reference.type": ("DATABRICKS_GIT_REFERENCE_TYPE",),
}

MULTI_CONF_ATTRS: list[tuple[str, tuple[str, ...], tuple[str, ...]]] = [
    (
        "databricks.job.run.id",
        (
            "spark.databricks.clusterUsageTags.jobRunId",
            "spark.databricks.clusterUsageTags.runId",
            "spark.databricks.job.runId",
            "spark.databricks.jobRunId",
            "spark.databricks.job.run.id",
        ),
        ("DATABRICKS_JOB_RUN_ID", "DATABRICKS_RUN_ID", "DATABRICKS_IDEMPOTENCY_TOKEN"),
    ),
    (
        "databricks.job.run.task.id",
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
    (
        "databricks.job.task.key",
        (
            "spark.databricks.clusterUsageTags.taskKey",
            "spark.databricks.clusterUsageTags.runName",
            "spark.databricks.job.taskKey",
            "spark.databricks.taskKey",
        ),
        ("DATABRICKS_TASK_KEY",),
    ),
]

NOTEBOOK_DIRECT_CONTEXT_ATTRS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("databricks.notebook.id", ("notebookId",)),
    ("databricks.notebook.name", ("notebookPath",)),
    ("databricks.user", ("userName",)),
)

NOTEBOOK_PAYLOAD_ATTRS: tuple[tuple[str, tuple[tuple[str, ...], ...]], ...] = (
    ("databricks.workspace.id", (("tags", "orgId"), ("orgId",), ("attributes", "orgId"))),
    ("databricks.cluster.id", (("tags", "clusterId"), ("clusterId",), ("attributes", "clusterId"))),
    ("databricks.cluster.name", (("tags", "clusterName"), ("clusterName",), ("attributes", "clusterName"))),
    (
        "databricks.cluster.source",
        (
            ("tags", "jobClusterType"),
            ("tags", "clusterSource"),
            ("attributes", "jobClusterType"),
            ("attributes", "clusterSource"),
        ),
    ),
    ("databricks.notebook.name", (("extraContext", "notebook_path"),)),
    (
        "databricks.user",
        (("tags", "user"), ("tags", "userName"), ("user",), ("attributes", "user"), ("attributes", "userName")),
    ),
)

JOB_ID_PAYLOAD_PATHS = (("tags", "jobId"), ("jobId",), ("attributes", "jobId"))
JOB_RUN_PARENT_PAYLOAD_PATHS = (
    ("tags", "multitaskParentRunId"),
    ("tags", "jobRunId"),
    ("tags", "parentRunId"),
    ("attributes", "multitaskParentRunId"),
    ("attributes", "jobRunId"),
    ("attributes", "parentRunId"),
)
JOB_RUN_CURRENT_PAYLOAD_PATHS = (
    ("rootRunId", "id"),
    ("rootRunId",),
    ("attributes", "rootRunId", "id"),
    ("attributes", "rootRunId"),
    ("currentRunId", "id"),
    ("currentRunId",),
    ("attributes", "currentRunId", "id"),
    ("attributes", "currentRunId"),
)
JOB_TASK_RUN_PAYLOAD_PATHS = (
    ("tags", "runId"),
    ("tags", "idInJob"),
    ("tags", "jobRunAttempt"),
    ("tags", "jobRunOriginalAttempt"),
    ("currentRunId", "id"),
    ("currentRunId",),
    ("attributes", "runId"),
    ("attributes", "idInJob"),
    ("attributes", "jobRunAttempt"),
    ("attributes", "jobRunOriginalAttempt"),
    ("attributes", "currentRunId", "id"),
    ("attributes", "currentRunId"),
)
JOB_TASK_KEY_PAYLOAD_PATHS = (
    ("tags", "taskKey"),
    ("tags", "runName"),
    ("taskKey",),
    ("attributes", "taskKey"),
    ("attributes", "runName"),
)
