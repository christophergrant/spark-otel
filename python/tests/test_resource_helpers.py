from __future__ import annotations

import io
import json
import pickle
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

from opentelemetry.sdk.resources import Resource

import pyspark_otel._resource_common as resource_common
import pyspark_otel._resource_detector as detector_mod
import pyspark_otel.resource as resource_mod
from tests.fakes import FakeSparkSession as _FakeSpark


def test_basic_resource_string_and_url_helpers():
    assert resource_common._clean_attr(None) == ""
    assert resource_common._clean_attr(" null ") == "null"
    assert resource_common._clean_attr(MagicMock()) == ""
    assert resource_common._clean_attr(" value ") == "value"
    assert resource_common._host_from_url("https://workspace.cloud.databricks.com/path") == (
        "workspace.cloud.databricks.com"
    )
    assert resource_common._host_from_url("workspace.cloud.databricks.com/") == "workspace.cloud.databricks.com"
    assert resource_common._normalize_workspace_url("workspace.cloud.databricks.com/") == (
        "https://workspace.cloud.databricks.com"
    )
    assert resource_common._cloud_from_app_url("https://app.aws.databricksapps.com") == "aws"
    assert resource_common._cloud_from_app_url("https://app.databricksapps.com") == ""


def test_build_resource_sets_spark_otel_sdk_attribution(monkeypatch):
    from pyspark_otel._resource_build import build_resource
    from pyspark_otel._zerobus import zerobus_telemetry_sdk_name

    monkeypatch.setattr(
        "pyspark_otel._resource_build._detected_resource_attrs",
        lambda _spark_session: {},
    )

    resource = build_resource(None, "svc")

    assert resource.attributes["service.name"] == "svc"
    assert resource.attributes["telemetry.sdk.name"] == zerobus_telemetry_sdk_name()


def test_build_resource_lets_user_resource_attrs_override_default_sdk_attribution(monkeypatch):
    from pyspark_otel._resource_build import build_resource

    monkeypatch.setattr(
        "pyspark_otel._resource_build._detected_resource_attrs",
        lambda _spark_session: {},
    )

    resource = build_resource(None, "svc", extra_attrs={"telemetry.sdk.name": "custom-sdk"})

    assert resource.attributes["telemetry.sdk.name"] == "custom-sdk"


def test_context_normalization_and_payload_merging():
    class _Getter:
        def get(self):
            return "Some(inner)"

    class _Ident:
        def id(self):
            return 123

    class _ToString:
        def toString(self):
            return "stringified"

    assert detector_mod._normalize_context_string(_Getter()) == "inner"
    assert detector_mod._normalize_context_string(_Ident()) == "123"
    assert detector_mod._normalize_context_string(_ToString()) == "stringified"
    assert detector_mod._normalize_context_string(MagicMock()) == ""
    assert detector_mod._normalize_context_string("None") == ""
    assert detector_mod._normalize_context_string(False) == ""

    class _Context:
        broken = property(lambda self: (_ for _ in ()).throw(RuntimeError("broken")))

        def currentRunId(self):
            return _Getter()

        def safeToJson(self):
            return json.dumps({"tags": {"jobGroup": "abc_job-12-run-34_xyz"}, "nested": {"a": 1}})

        def toJson(self):
            return json.dumps({"nested": {"b": 2}, "jobId": "12"})

    ctx = _Context()
    payload = detector_mod._context_json_payload(ctx)

    assert detector_mod._context_value(ctx, "missing", "currentRunId") == "inner"
    assert payload == {"tags": {"jobGroup": "abc_job-12-run-34_xyz"}, "nested": {"a": 1, "b": 2}, "jobId": "12"}
    assert detector_mod._payload_value(payload, ("nested", "b")) == "2"
    assert detector_mod._parse_job_group(payload) == {
        "databricks.job.id": "12",
        "databricks.job.run.task.id": "34",
    }


def test_context_helpers_ignore_throwing_accessors_and_bad_json():
    class _Broken:
        broken = property(lambda self: (_ for _ in ()).throw(RuntimeError("broken")))

        def get(self):
            raise RuntimeError("broken")

        def id(self):
            raise RuntimeError("broken")

        def toString(self):
            raise RuntimeError("broken")

        def safeToJson(self):
            return "{bad json"

        def toJson(self):
            raise RuntimeError("broken")

    assert detector_mod._normalize_context_string(_Broken()) == ""
    assert detector_mod._context_value(_Broken(), "broken", "missing") == ""
    assert detector_mod._context_json_payload(_Broken()) == {}
    assert detector_mod._payload_value({"a": {"b": "c"}}, ("a", "missing"), ("a", "b")) == "c"
    assert detector_mod._parse_job_group({"jobGroup": "not-a-job-group"}) == {}


def test_job_run_id_and_compute_type_detection():
    assert detector_mod._job_run_id_from_cluster_name(
        {"databricks.cluster.name": "job-123-run-456", "databricks.job.id": "123"}
    ) == "456"
    assert detector_mod._job_run_id_from_cluster_name(
        {"databricks.cluster.name": "job-999-run-456", "databricks.job.id": "123"}
    ) == ""

    assert detector_mod._detect_compute_type(_FakeSpark({"pipelines.id": "pipe"}), {}) == "dlt_pipeline"
    assert detector_mod._detect_compute_type(
        _FakeSpark({"spark.databricks.clusterUsageTags.clusterSource": "JOB"}),
        {},
    ) == "job_cluster"
    assert detector_mod._detect_compute_type(
        _FakeSpark({"spark.databricks.clusterUsageTags.clusterSource": "JOB_CLUSTER"}),
        {},
    ) == "job_cluster"
    assert detector_mod._detect_compute_type(
        _FakeSpark({"spark.databricks.clusterUsageTags.clusterSource": "PIPELINE"}),
        {},
    ) == "dlt_pipeline"
    assert detector_mod._detect_compute_type(
        _FakeSpark({"spark.databricks.clusterUsageTags.clusterSource": "SERVERLESS"}),
        {},
    ) == "serverless"
    assert detector_mod._detect_compute_type(
        _FakeSpark({"spark.databricks.clusterUsageTags.clusterSource": "UI"}),
        {},
    ) == "interactive"
    assert (
        detector_mod._detect_compute_type(
            _FakeSpark({}),
            {"databricks.environment.version": "4", "databricks.job.id": "123"},
        )
        == "serverless"
    )
    assert detector_mod._detect_compute_type(_FakeSpark({}), {"databricks.job.id": "123"}) == "job_cluster"

    assert detector_mod._detect_compute_type(
        _FakeSpark({"spark.databricks.clusterUsageTags.clusterSource": 123}),
        {},
    ) == "interactive"
    assert detector_mod._detect_compute_type(
        _FakeSpark({"spark.databricks.clusterUsageTags.clusterSource": False}),
        {},
    ) == "unknown"


def test_detect_compute_type_uses_serverless_heuristic(monkeypatch):
    monkeypatch.setattr(detector_mod, "_is_serverless", lambda spark, attrs=None: True)

    assert detector_mod._detect_compute_type(_FakeSpark({}), {}) == "serverless"


def test_surface_inference_respects_runtime_signals(monkeypatch):
    attrs = {"databricks.app.name": "midas"}
    detector_mod._set_inferred_surface(attrs, None)
    assert attrs["databricks.surface"] == "apps"

    attrs = {"databricks.model_serving.endpoint.name": "endpoint"}
    detector_mod._set_inferred_surface(attrs, None)
    assert attrs["databricks.surface"] == "model_serving"

    attrs = {"databricks.pipeline.id": "pipe"}
    detector_mod._set_inferred_surface(attrs, None)
    assert attrs["databricks.surface"] == "sdp"

    attrs = {"databricks.compute.type": "serverless"}
    detector_mod._set_inferred_surface(attrs, None)
    assert attrs["databricks.surface"] == "serverless"

    attrs = {"databricks.compute.type": "job_cluster"}
    detector_mod._set_inferred_surface(attrs, None)
    assert attrs["databricks.surface"] == "classic"

    monkeypatch.setattr(detector_mod, "_is_spark_connect", lambda spark: True)
    attrs = {}
    detector_mod._set_inferred_surface(attrs, object())
    assert attrs["databricks.surface"] == "spark_connect"


def test_environment_version_and_ai_runtime_detection(monkeypatch):
    attrs = {"databricks.runtime.version": "client.5.1-py3"}
    detector_mod._detect_environment_version(attrs)
    assert attrs["databricks.environment.version"] == "5"
    assert attrs["databricks.runtime.client.version"] == "5.1"

    attrs = {}
    monkeypatch.setenv("DATABRICKS_SERVERLESS_ENVIRONMENT_VERSION", "4")
    monkeypatch.setenv("AIR_RUNTIME_VERSION", "2026.01")
    detector_mod._detect_environment_version(attrs)
    assert attrs["databricks.environment.version"] == "4"
    assert attrs["databricks.environment.name"] == "ai"
    assert attrs["databricks.ai.runtime.version"] == "2026.01"

    attrs = {"databricks.environment.version": "existing"}
    detector_mod._detect_environment_version(attrs)
    assert attrs == {"databricks.environment.version": "existing"}


def test_detect_runtime_version_reads_env_or_dbr_file(monkeypatch):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "15.4.x-scala2.12")
    assert detector_mod._detect_runtime_version() == "15.4.x-scala2.12"

    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setattr(detector_mod, "open", lambda *_args, **_kwargs: io.StringIO("16.0\n"), raising=False)
    assert detector_mod._detect_runtime_version() == "16.0"


def test_has_nvidia_gpu_uses_env_or_driver_path(monkeypatch):
    monkeypatch.setenv("NVIDIA_VISIBLE_DEVICES", "GPU-1")
    assert detector_mod._has_nvidia_gpu() is True

    monkeypatch.setenv("NVIDIA_VISIBLE_DEVICES", "void")
    monkeypatch.setattr(detector_mod.os.path, "isdir", lambda path: path == "/proc/driver/nvidia")
    assert detector_mod._has_nvidia_gpu() is True


def test_gpu_detection_from_nvidia_smi_and_torch(monkeypatch):
    attrs = {}
    monkeypatch.setattr(detector_mod, "_has_nvidia_gpu", lambda: True)
    monkeypatch.setattr(
        detector_mod.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(
            args=args,
            returncode=0,
            stdout="NVIDIA A10, 535.1, 24000, 8.6\nNVIDIA A10, 535.1, 24000, 8.6\n",
            stderr="",
        ),
    )
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(version=SimpleNamespace(cuda="12.1")))

    detector_mod._detect_gpu(attrs)

    assert attrs["databricks.gpu.count"] == "2"
    assert attrs["databricks.gpu.name"] == "NVIDIA A10"
    assert attrs["databricks.gpu.driver.version"] == "535.1"
    assert attrs["databricks.gpu.memory.total_mib"] == "24000"
    assert attrs["databricks.gpu.compute.capability"] == "8.6"
    assert attrs["databricks.gpu.cuda.version"] == "12.1"


def test_gpu_detection_noops_without_gpu_or_parseable_output(monkeypatch):
    attrs = {}
    monkeypatch.setattr(detector_mod, "_has_nvidia_gpu", lambda: False)
    detector_mod._detect_gpu(attrs)
    assert attrs == {}

    monkeypatch.setattr(
        detector_mod.subprocess,
        "run",
        lambda *args, **kwargs: (_ for _ in ()).throw(OSError("nvidia-smi missing")),
    )
    detector_mod._detect_gpu(attrs)
    assert attrs == {}

    monkeypatch.setattr(
        detector_mod.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(args=args, returncode=1, stdout="", stderr="failed"),
    )
    detector_mod._detect_gpu(attrs)
    assert attrs == {}

    monkeypatch.setattr(detector_mod, "_has_nvidia_gpu", lambda: True)
    monkeypatch.setattr(
        detector_mod.subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(args=args, returncode=0, stdout="bad-line\n", stderr=""),
    )
    detector_mod._detect_gpu(attrs)
    assert attrs == {}


def test_set_if_and_boolish_helpers():
    attrs = {}
    detector_mod._set_if(attrs, "key", lambda: " value ")
    detector_mod._set_if(attrs, "key", lambda: "ignored")
    detector_mod._set_if(attrs, "missing", lambda: (_ for _ in ()).throw(RuntimeError("boom")))

    assert attrs == {"key": "value"}
    assert detector_mod._boolish(True) is True
    assert detector_mod._boolish(" yes ") is True
    assert detector_mod._boolish("off") is False
    assert detector_mod._boolish(1) is False


def test_detect_notebook_context_extracts_payload_and_context_attrs(monkeypatch):
    class _Opt:
        def __init__(self, value):
            self._value = value

        def get(self):
            return self._value

    class _Context:
        def notebookId(self):
            return _Opt("nb-1")

        def notebookPath(self):
            return _Opt("/Users/me/notebook")

        def userName(self):
            return _Opt("user@example.com")

        def jobId(self):
            return "job-1"

        def parentRunId(self):
            return "parent-run"

        def safeToJson(self):
            return json.dumps(
                {
                    "tags": {
                        "orgId": "123",
                        "clusterId": "cluster-1",
                        "clusterName": "job-1-run-999",
                        "jobClusterType": "JOB",
                        "runId": "task-run",
                        "taskKey": "task-a",
                    },
                    "extraContext": {"notebook_path": "/Workspace/Notebook"},
                }
            )

    ctx = _Context()
    dbutils = SimpleNamespace(
        notebook=SimpleNamespace(
            entry_point=SimpleNamespace(
                getDbutils=lambda: SimpleNamespace(
                    notebook=lambda: SimpleNamespace(getContext=lambda: ctx),
                )
            )
        )
    )
    monkeypatch.setitem(
        sys.modules,
        "IPython",
        SimpleNamespace(get_ipython=lambda: SimpleNamespace(user_ns={"dbutils": dbutils})),
    )
    monkeypatch.setitem(sys.modules, "dbruntime", SimpleNamespace(UserNamespaceInitializer=object()))

    attrs = {}
    resource_mod.DatabricksResourceDetector()._detect_notebook_context(attrs)

    assert attrs["databricks.notebook.id"] == "nb-1"
    assert attrs["databricks.workspace.id"] == "123"
    assert attrs["databricks.cluster.source"] == "JOB"
    assert attrs["databricks.job.id"] == "job-1"
    assert attrs["databricks.job.run.id"] == "parent-run"
    assert attrs["databricks.job.run.task.id"] == "task-run"
    assert attrs["databricks.job.task.key"] == "task-a"


def test_detect_spark_user_and_app_identity_helpers(monkeypatch):
    detector = resource_mod.DatabricksResourceDetector(
        _FakeSpark({"spark.app.name": "app", "spark.app.id": "app-id"})
    )
    detector._spark.sparkContext = SimpleNamespace(sparkUser=lambda: "spark-user")
    attrs = {}

    detector._detect_spark_app(attrs)
    detector._detect_spark_user(attrs)

    assert attrs["spark.app.name"] == "app"
    assert attrs["spark.app.id"] == "app-id"
    assert attrs["spark.user"] == "spark-user"

    attrs = {"spark.user": "existing"}
    detector._detect_spark_user(attrs)
    assert attrs["spark.user"] == "existing"


def test_detect_attributes_uses_env_fallbacks_without_spark(monkeypatch):
    monkeypatch.setenv("DATABRICKS_WORKSPACE_ID", "123")
    monkeypatch.setenv("DATABRICKS_JOB_RUN_ID", "run-1")
    monkeypatch.setenv("DATABRICKS_TASK_KEY", "task-a")
    monkeypatch.setattr(detector_mod, "_detect_runtime_version", lambda: "")
    monkeypatch.setattr(detector_mod, "_detect_gpu", lambda attrs: None)

    attrs = resource_mod.DatabricksResourceDetector().detect_attributes()

    assert attrs["databricks.workspace.id"] == "123"
    assert attrs["databricks.job.run.id"] == "run-1"
    assert attrs["databricks.job.task.key"] == "task-a"


def test_detect_returns_empty_resource_when_no_attrs(monkeypatch):
    monkeypatch.setattr(resource_mod.DatabricksResourceDetector, "detect_attributes", lambda self: {})

    resource = resource_mod.DatabricksResourceDetector().detect()

    assert resource.attributes == {}


def test_connect_serverless_and_session_id_helpers(monkeypatch):
    assert detector_mod._looks_like_serverless_connect_notebook(None) is False
    assert detector_mod._looks_like_serverless_connect_notebook(
        {"databricks.cluster.id": "cluster", "databricks.notebook.id": "nb"}
    ) is True

    client = SimpleNamespace(_channel=object(), _builder=SimpleNamespace(_config=SimpleNamespace(serverless=True)))
    assert detector_mod._connect_builder_marks_serverless(client) is True
    client = SimpleNamespace(
        _channel=object(),
        _builder=SimpleNamespace(_config=SimpleNamespace(serverless_compute_id="auto")),
    )
    assert detector_mod._connect_builder_marks_serverless(client) is True

    inner = SimpleNamespace(_channel_key=SimpleNamespace(options=(("x-databricks-session-id", "sess-channel"),)))
    channel_client = SimpleNamespace(_channel=SimpleNamespace(_channel=inner), _builder=SimpleNamespace())
    monkeypatch.setattr(detector_mod, "_get_connect_client", lambda spark: channel_client)

    assert detector_mod._is_spark_connect(object()) is True
    assert detector_mod._is_serverless(object(), attrs={}) is False
    assert detector_mod._detect_connect_session_id(object()) == "sess-channel"

    channel_client.session_id = "sess-client"
    assert detector_mod._detect_connect_session_id(object()) == "sess-client"

    channel_client.session_id = ""
    channel_client._builder._session_id = "sess-builder"
    assert detector_mod._detect_connect_session_id(object()) == "sess-builder"


def test_serializable_resource_round_trips_json_pickle_and_resource_equality():
    resource = Resource({"service.name": "svc"}, schema_url="https://schema.example.com")
    serializable = resource_mod.SerializableResource.from_resource(resource)

    assert serializable.attributes == {"service.name": "svc"}
    assert serializable.schema_url == "https://schema.example.com"
    assert resource_mod.SerializableResource.from_dict(serializable.to_dict()) == serializable
    assert resource_mod.SerializableResource.from_json(serializable.to_json()) == serializable
    assert resource_mod.SerializableResource.from_pickle(serializable.to_pickle()) == serializable
    assert pickle.loads(pickle.dumps(serializable)) == serializable
    assert serializable == resource
    assert serializable != object()
    assert "SerializableResource" in repr(serializable)
