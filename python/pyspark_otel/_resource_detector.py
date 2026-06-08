"""Databricks resource detection and serialization for OpenTelemetry."""

from __future__ import annotations

import json
import logging
import os
import re
import subprocess
from typing import Any

from opentelemetry.sdk.resources import Resource, ResourceDetector

from pyspark_otel._resource_common import _clean_attr, _first_env, _normalize_workspace_url
from pyspark_otel._resource_surfaces import (
    DatabricksAppResourceDetector,
    DatabricksModelServingResourceDetector,
)
from pyspark_otel._resource_tables import (
    CONF_ATTR_MAP,
    ENV_ATTR_MAP,
    JOB_CLUSTER_NAME_RE,
    JOB_GROUP_RE,
    JOB_ID_PAYLOAD_PATHS,
    JOB_RUN_CURRENT_PAYLOAD_PATHS,
    JOB_RUN_PARENT_PAYLOAD_PATHS,
    JOB_TASK_KEY_PAYLOAD_PATHS,
    JOB_TASK_RUN_PAYLOAD_PATHS,
    MULTI_CONF_ATTRS,
    NOTEBOOK_DIRECT_CONTEXT_ATTRS,
    NOTEBOOK_PAYLOAD_ATTRS,
)
from pyspark_otel.config import conf_get as _conf_get
from pyspark_otel.config import first_conf_value as _first_conf_value
from pyspark_otel.telemetry_policy import sanitize_telemetry_attributes

logger = logging.getLogger("pyspark.otel.resource")


def _normalize_context_string(value: Any) -> str:
    if value is None:
        return ""
    if type(value).__module__ == "unittest.mock":
        return ""
    if isinstance(value, str):
        text = value.strip()
        if not text or text.lower() in ("null", "none"):
            return ""
        if text.startswith("Some(") and text.endswith(")"):
            text = text[5:-1].strip()
        return text
    if isinstance(value, bool):
        return ""
    if isinstance(value, (int, float)):
        return str(value)
    for name in ("get", "id", "toString"):
        nested = _safe_attr_value(value, name)
        if nested is not None:
            return _normalize_context_string(nested)
    return ""


def _safe_attr_value(owner: Any, name: str) -> Any:
    try:
        value = getattr(owner, name)
    except Exception:
        return None
    if not callable(value):
        return value
    try:
        return value()
    except Exception:
        return None


def _context_value(ctx: Any, *names: str) -> str:
    for name in names:
        normalized = _normalize_context_string(_safe_attr_value(ctx, name))
        if normalized:
            return normalized
    return ""


def _context_json_payload(ctx: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for method_name in ("safeToJson", "toJson"):
        rendered = _safe_attr_value(ctx, method_name)
        if not isinstance(rendered, str) or not rendered.strip():
            continue
        try:
            parsed = json.loads(rendered)
        except (TypeError, json.JSONDecodeError):
            continue
        if isinstance(parsed, dict):
            payload = _merge_payload_dicts(payload, parsed)
    return payload


def _merge_payload_dicts(base: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, value in extra.items():
        existing = merged.get(key)
        if isinstance(existing, dict) and isinstance(value, dict):
            merged[key] = _merge_payload_dicts(existing, value)
        else:
            merged[key] = value
    return merged


def _payload_value(payload: dict[str, Any], *paths: tuple[str, ...]) -> str:
    for path in paths:
        current: Any = payload
        for part in path:
            if isinstance(current, dict) and part in current:
                current = current[part]
            else:
                current = None
                break
        normalized = _normalize_context_string(current)
        if normalized:
            return normalized
    return ""


def _parse_job_group(payload: dict[str, Any]) -> dict[str, str]:
    job_group = _payload_value(payload, ("jobGroup",), ("tags", "jobGroup"), ("attributes", "jobGroup"))
    if not job_group:
        return {}
    match = JOB_GROUP_RE.search(job_group)
    if match is None:
        return {}
    return {
        "databricks.job.id": match.group("job_id"),
        "databricks.job.run.task.id": match.group("task_run_id"),
    }


def _job_run_id_from_cluster_name(attrs: dict[str, str]) -> str:
    cluster_name = attrs.get("databricks.cluster.name", "")
    expected_job_id = attrs.get("databricks.job.id", "")
    if not cluster_name or not expected_job_id:
        return ""
    match = JOB_CLUSTER_NAME_RE.search(cluster_name)
    if match is None or match.group("job_id") != expected_job_id:
        return ""
    return match.group("job_run_id")


def _detect_conf_attrs(spark) -> dict[str, str]:
    attrs: dict[str, str] = {}
    if spark is None:
        return attrs
    for conf_key, attr_key in CONF_ATTR_MAP.items():
        value = _clean_attr(_conf_get(spark, conf_key))
        if value:
            attrs[attr_key] = value
    return attrs


def _merge_env_fallback_attrs(attrs: dict[str, str]) -> None:
    for attr_key, env_keys in ENV_ATTR_MAP.items():
        if attr_key in attrs:
            continue
        value = _first_env(*env_keys)
        if value:
            attrs[attr_key] = value


def _merge_multi_conf_attrs(attrs: dict[str, str], spark) -> None:
    for attr_key, conf_keys, env_keys in MULTI_CONF_ATTRS:
        value = (
            _clean_attr(_first_conf_value(spark, conf_keys)) or _first_env(*env_keys)
            if spark is not None
            else _first_env(*env_keys)
        )
        if value:
            attrs[attr_key] = value


def _merge_surface_attrs(attrs: dict[str, str]) -> None:
    attrs.update(DatabricksModelServingResourceDetector(force=False).detect_attributes())
    attrs.update(DatabricksAppResourceDetector(force=False).detect_attributes())


class DatabricksResourceDetector(ResourceDetector):
    """Detect Databricks environment attributes and return an OTel Resource."""

    def __init__(self, spark_session=None, *, raise_on_error: bool = False):
        super().__init__(raise_on_error=raise_on_error)
        self._spark = spark_session

    def detect(self) -> Resource:
        """Return an OTel ``Resource`` with detected Databricks attributes.

        Returns an empty ``Resource`` if not running on Databricks.
        """
        attrs = self.detect_attributes()
        if not attrs:
            return Resource.get_empty()
        return Resource(attrs)

    def detect_attributes(self) -> dict[str, str]:
        """Return a dict of detected Databricks resource attributes.

        This is the raw attribute dict, useful when you want to merge
        with other attributes before creating a Resource.
        """
        attrs = _detect_conf_attrs(self._spark)
        _merge_env_fallback_attrs(attrs)
        _merge_multi_conf_attrs(attrs, self._spark)

        self._detect_spark_app(attrs)

        if "databricks.workspace.url" not in attrs:
            url = self._detect_workspace_url()
            if url:
                attrs["databricks.workspace.url"] = url

        if "databricks.runtime.version" not in attrs:
            version = _detect_runtime_version()
            if version:
                attrs["databricks.runtime.version"] = version

        _detect_environment_version(attrs)
        self._detect_notebook_context(attrs)

        if "databricks.job.run.id" not in attrs:
            job_run_id = _job_run_id_from_cluster_name(attrs)
            if job_run_id:
                attrs["databricks.job.run.id"] = job_run_id

        self._detect_spark_user(attrs)

        if self._spark is not None and attrs:
            attrs["databricks.compute.type"] = _detect_compute_type(self._spark, attrs)

        _merge_surface_attrs(attrs)
        _detect_gpu(attrs)
        _set_inferred_surface(attrs, self._spark)

        return sanitize_telemetry_attributes(attrs, spark_session=self._spark)

    def _detect_workspace_url(self) -> str:
        url = os.getenv("DATABRICKS_HOST", "")
        if url:
            return _normalize_workspace_url(url)
        try:
            from databricks.sdk.config import Config
            cfg = Config()
            if cfg.host:
                return _normalize_workspace_url(cfg.host)
        except Exception as e:
            logger.debug("Failed to detect workspace_url: %s: %s", type(e).__name__, e)
        return ""

    def _detect_notebook_context(self, attrs: dict[str, str]) -> None:
        try:
            import IPython
            from dbruntime import UserNamespaceInitializer  # noqa: F401
            ip = IPython.get_ipython()
            if ip is None:
                return
            dbutils = ip.user_ns.get("dbutils")
            if dbutils is None:
                return
            ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
            for attr_key, context_names in NOTEBOOK_DIRECT_CONTEXT_ATTRS:
                _set_if(attrs, attr_key, lambda names=context_names: _context_value(ctx, *names))

            payload = _context_json_payload(ctx)
            job_group_attrs = _parse_job_group(payload)
            notebook_attrs = [
                (attr_key, _payload_value(payload, *paths)) for attr_key, paths in NOTEBOOK_PAYLOAD_ATTRS
            ]
            notebook_attrs.extend(
                [
                    (
                        "databricks.job.id",
                        _context_value(ctx, "jobId")
                        or _payload_value(payload, *JOB_ID_PAYLOAD_PATHS)
                        or job_group_attrs.get("databricks.job.id", ""),
                    ),
                    (
                        "databricks.job.run.id",
                        _context_value(ctx, "jobRunId", "parentRunId")
                        or _payload_value(payload, *JOB_RUN_PARENT_PAYLOAD_PATHS)
                        or _context_value(ctx, "rootRunId")
                        or _payload_value(payload, *JOB_RUN_CURRENT_PAYLOAD_PATHS)
                        or _context_value(ctx, "currentRunId"),
                    ),
                    (
                        "databricks.job.run.task.id",
                        _payload_value(payload, *JOB_TASK_RUN_PAYLOAD_PATHS)
                        or job_group_attrs.get("databricks.job.run.task.id", ""),
                    ),
                    ("databricks.job.task.key", _payload_value(payload, *JOB_TASK_KEY_PAYLOAD_PATHS)),
                ]
            )
            for attr_key, value in notebook_attrs:
                if value and attr_key not in attrs:
                    attrs[attr_key] = value
        except Exception as e:
            logger.debug("Failed to detect notebook_context: %s: %s", type(e).__name__, e)

    def _detect_spark_user(self, attrs: dict[str, str]) -> None:
        if self._spark is None or "spark.user" in attrs:
            return
        try:
            spark_context = getattr(self._spark, "sparkContext", None)
            if spark_context is None:
                return
            spark_user = getattr(spark_context, "sparkUser", None)
            if not callable(spark_user):
                return
            value = spark_user()
            if isinstance(value, str) and value:
                attrs["spark.user"] = value
        except Exception as e:
            logger.debug("Failed to detect spark_user: %s: %s", type(e).__name__, e)

    def _detect_spark_app(self, attrs: dict[str, str]) -> None:
        if self._spark is None:
            return

        app_name = _clean_attr(_conf_get(self._spark, "spark.app.name"))
        if app_name and "spark.app.name" not in attrs:
            attrs["spark.app.name"] = app_name

        app_id = _clean_attr(_conf_get(self._spark, "spark.app.id")) or _detect_connect_session_id(self._spark)
        if app_id and "spark.app.id" not in attrs:
            attrs["spark.app.id"] = app_id

def _set_if(attrs: dict[str, str], key: str, getter) -> None:
    if key not in attrs:
        try:
            value = _clean_attr(getter())
            if value:
                attrs[key] = value
        except Exception:
            pass


def _detect_compute_type(spark_session, attrs: dict[str, str]) -> str:
    """Detect Databricks compute type from SparkConf, mirroring JVM DatabricksDetector."""
    if _normalize_context_string(_conf_get(spark_session, "pipelines.id")):
        return "dlt_pipeline"
    cluster_source = _normalize_context_string(
        _conf_get(spark_session, "spark.databricks.clusterUsageTags.clusterSource")
    ).upper()
    if not cluster_source:
        cluster_source = str(attrs.get("databricks.cluster.source", "")).strip().upper()
    if cluster_source == "JOB":
        return "job_cluster"
    if cluster_source == "JOB_CLUSTER":
        return "job_cluster"
    if cluster_source in ("PIPELINE", "PIPELINE_MAINTENANCE"):
        return "dlt_pipeline"
    if cluster_source == "SERVERLESS":
        return "serverless"
    if cluster_source:
        return "interactive"
    if _is_serverless(spark_session, attrs=attrs):
        return "serverless"
    if attrs.get("databricks.environment.version"):
        return "serverless"
    if attrs.get("databricks.job.id"):
        return "job_cluster"
    return "unknown"


def _set_inferred_surface(attrs: dict[str, str], spark_session) -> None:
    """Set a stable Databricks execution surface from detected runtime facts."""
    if attrs.get("databricks.surface"):
        return

    compute_type = str(attrs.get("databricks.compute.type", "") or "").strip().lower()
    if attrs.get("databricks.app.name") or compute_type == "app":
        attrs["databricks.surface"] = "apps"
        return
    if (
        attrs.get("databricks.model_serving.endpoint.name")
        or attrs.get("databricks.model_serving.model.name")
        or compute_type == "model_serving"
    ):
        attrs["databricks.surface"] = "model_serving"
        return
    if attrs.get("sdp.pipeline.id") or attrs.get("databricks.pipeline.id") or compute_type == "dlt_pipeline":
        attrs["databricks.surface"] = "sdp"
        return
    if compute_type == "serverless":
        attrs["databricks.surface"] = "serverless"
        return
    if compute_type in {"job_cluster", "interactive"}:
        attrs["databricks.surface"] = "classic"
        return
    if spark_session is not None and _is_spark_connect(spark_session):
        attrs["databricks.surface"] = "spark_connect"


def _detect_runtime_version() -> str:
    version = os.getenv("DATABRICKS_RUNTIME_VERSION", "")
    if version:
        return version
    try:
        with open("/databricks/DBR_VERSION") as f:
            return f.read().strip()
    except Exception:
        return ""


_CLIENT_VERSION_RE = re.compile(r"(?:^|[^\d])client\.(\d+)\.(\d+)(?:[^\d]|$)", re.I)


def _detect_environment_version(attrs: dict[str, str]) -> None:
    """Detect the Databricks serverless environment version (e.g. "4", "5").

    Serverless runtime strings look like ``client.4.10`` (env v4) or
    ``client.5.1`` (env v5). We also check env vars that Databricks sometimes
    sets on serverless / model serving compute.
    """
    if "databricks.environment.version" in attrs:
        return

    env_version = _first_env(
        "DATABRICKS_SERVERLESS_COMPUTE_VERSION",
        "DATABRICKS_SERVERLESS_ENVIRONMENT_VERSION",
        "DATABRICKS_ENVIRONMENT_VERSION",
    )
    client_version = ""

    runtime_version = attrs.get("databricks.runtime.version", "")
    if runtime_version:
        match = _CLIENT_VERSION_RE.search(runtime_version)
        if match:
            client_version = f"{match.group(1)}.{match.group(2)}"
            if not env_version:
                env_version = match.group(1)

    if env_version:
        attrs["databricks.environment.version"] = env_version
    if client_version:
        attrs["databricks.runtime.client.version"] = client_version

    air_version = os.getenv("AIR_RUNTIME_VERSION", "").strip()
    if air_version:
        attrs["databricks.environment.name"] = "ai"
        attrs["databricks.ai.runtime.version"] = air_version


def _has_nvidia_gpu() -> bool:
    if os.getenv("NVIDIA_VISIBLE_DEVICES", "").strip() not in ("", "void"):
        return True
    return os.path.isdir("/proc/driver/nvidia")


def _detect_gpu(attrs: dict[str, str]) -> None:
    """Populate ``databricks.gpu.*`` attrs via ``nvidia-smi`` + torch.

    Gated on ``_has_nvidia_gpu()`` so non-GPU compute pays no subprocess cost.
    """
    if not _has_nvidia_gpu():
        return

    try:
        out = subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=name,driver_version,memory.total,compute_cap",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError) as e:
        logger.debug("nvidia-smi failed: %s: %s", type(e).__name__, e)
        return

    if out.returncode != 0:
        return

    lines = [ln.strip() for ln in out.stdout.splitlines() if ln.strip()]
    if not lines:
        return

    parsed = [
        {"name": parts[0], "driver": parts[1], "memory_mib": parts[2], "cap": parts[3]}
        for line in lines
        if len(parts := [part.strip() for part in line.split(",")]) >= 4
    ]
    if not parsed:
        return

    first = parsed[0]
    attrs["databricks.gpu.count"] = str(len(parsed))
    if first["name"]:
        attrs["databricks.gpu.name"] = first["name"]
    if first["driver"]:
        attrs["databricks.gpu.driver.version"] = first["driver"]
    if first["memory_mib"]:
        attrs["databricks.gpu.memory.total_mib"] = first["memory_mib"]
    if first["cap"]:
        attrs["databricks.gpu.compute.capability"] = first["cap"]

    try:
        import torch

        cuda_version = getattr(torch.version, "cuda", None)
        if cuda_version:
            attrs["databricks.gpu.cuda.version"] = str(cuda_version)
    except Exception as e:
        logger.debug("torch cuda version lookup failed: %s: %s", type(e).__name__, e)


def _get_connect_client(spark_session):
    if spark_session is None:
        return None
    try:
        return spark_session.client
    except Exception:
        return None


def _is_spark_connect(spark_session) -> bool:
    client = _get_connect_client(spark_session)
    return client is not None and hasattr(client, "_channel")


def _boolish(value) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on", "y"}
    return False


def _connect_builder_marks_serverless(client) -> bool:
    candidates = (
        client,
        getattr(client, "_builder", None),
        getattr(getattr(client, "_builder", None), "_config", None),
    )
    names = (
        "serverless",
        "_serverless",
        "is_serverless",
        "_is_serverless",
        "serverless_compute",
        "_serverless_compute",
        "serverless_enabled",
        "_serverless_enabled",
    )
    id_names = ("serverless_compute_id", "_serverless_compute_id")
    for owner in candidates:
        if owner is None:
            continue
        for name in names:
            if _boolish(_safe_attr_value(owner, name)):
                return True
        for name in id_names:
            value = _normalize_context_string(_safe_attr_value(owner, name)).lower()
            if value and value not in {"0", "false", "off", "disabled"}:
                return True
    return False


def _connect_channel_options(client):
    try:
        inner = client._channel._channel
        channel_key = getattr(inner, "_channel_key", None)
        return getattr(channel_key, "options", ()) or ()
    except Exception:
        return ()


def _looks_like_serverless_connect_notebook(attrs: dict[str, str] | None) -> bool:
    if not attrs:
        return False
    return bool(
        attrs.get("databricks.cluster.id")
        and attrs.get("databricks.notebook.id")
        and not attrs.get("databricks.cluster.source")
        and not attrs.get("databricks.cluster.name")
    )


def _is_serverless(spark_session, attrs: dict[str, str] | None = None) -> bool:
    client = _get_connect_client(spark_session)
    if client is None or not hasattr(client, "_channel"):
        return False
    if _connect_builder_marks_serverless(client):
        return True
    if _looks_like_serverless_connect_notebook(attrs):
        return True
    for key, _val in _connect_channel_options(client):
        if key == "x-databricks-session-id":
            return _looks_like_serverless_connect_notebook(attrs) or _connect_builder_marks_serverless(client)
    return False


def _detect_connect_session_id(spark_session) -> str:
    client = _get_connect_client(spark_session)
    if client is None:
        return ""

    for owner in (client, getattr(client, "_builder", None)):
        for attr in ("session_id", "_session_id"):
            value = _safe_attr_value(owner, attr)
            if isinstance(value, str) and value.strip():
                return value

    for key, value in _connect_channel_options(client):
        if key == "x-databricks-session-id" and isinstance(value, str) and value.strip():
            return value

    return ""


class SerializableResource:
    """Pickle/JSON-safe wrapper for OTel ``Resource`` objects."""

    def __init__(self, resource=None):
        if resource is not None:
            self._attributes = {str(k): v for k, v in resource.attributes.items()}
            self._schema_url = getattr(resource, "schema_url", None)
        else:
            self._attributes = {}
            self._schema_url = None

    @classmethod
    def from_resource(cls, resource) -> SerializableResource:
        return cls(resource)

    def to_resource(self):
        from opentelemetry.sdk.resources import Resource
        return Resource(self._attributes, schema_url=self._schema_url)

    def to_dict(self) -> dict[str, Any]:
        return {"attributes": self._attributes, "schema_url": self._schema_url}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SerializableResource:
        instance = cls()
        instance._attributes = data.get("attributes", {})
        instance._schema_url = data.get("schema_url")
        return instance

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, json_str: str) -> SerializableResource:
        return cls.from_dict(json.loads(json_str))

    def to_pickle(self) -> bytes:
        """Serialize to bytes using JSON (safe for broadcast across executors)."""
        return self.to_json().encode("utf-8")

    @classmethod
    def from_pickle(cls, pickle_bytes: bytes) -> SerializableResource:
        """Deserialize from the JSON bytes produced by ``to_pickle``."""
        return cls.from_json(pickle_bytes.decode("utf-8"))

    @property
    def attributes(self) -> dict[str, Any]:
        return self._attributes.copy()

    @property
    def schema_url(self) -> str | None:
        return self._schema_url

    def __eq__(self, other: Any) -> bool:
        if isinstance(other, SerializableResource):
            return self._attributes == other._attributes and self._schema_url == other._schema_url
        try:
            from opentelemetry.sdk.resources import Resource
            if isinstance(other, Resource):
                return (
                    self._attributes == {str(k): v for k, v in other.attributes.items()}
                    and self._schema_url == getattr(other, "schema_url", None)
                )
        except ImportError:
            pass
        return False

    def __repr__(self) -> str:
        return f"SerializableResource(attributes={self._attributes}, schema_url={self._schema_url})"
