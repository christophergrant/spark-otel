"""Tests for MLflow env-based resource attribute detection.

When MLflow auto-logging is in use — interactive notebook runs, jobs with
``mlflow.autolog()``, or Databricks-managed training jobs — MLflow sets
``MLFLOW_EXPERIMENT_ID``, ``MLFLOW_EXPERIMENT_NAME``, and ``MLFLOW_RUN_ID``
into the process env. These should surface on the OTel resource so traces
and metrics emitted from the same process can be joined back to MLflow.
"""

from pyspark_otel.resource import DatabricksResourceDetector


def test_mlflow_experiment_and_run_env_detected(monkeypatch):
    monkeypatch.setenv("MLFLOW_EXPERIMENT_ID", "987654321")
    monkeypatch.setenv("MLFLOW_EXPERIMENT_NAME", "/Users/chris/demo-exp")
    monkeypatch.setenv("MLFLOW_RUN_ID", "abcdef0123456789abcdef0123456789")

    attrs = DatabricksResourceDetector(None).detect_attributes()
    assert attrs["databricks.mlflow.experiment.id"] == "987654321"
    assert attrs["databricks.mlflow.experiment.name"] == "/Users/chris/demo-exp"
    assert attrs["databricks.mlflow.run.id"] == "abcdef0123456789abcdef0123456789"


def test_mlflow_tracking_uri_detected(monkeypatch):
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "databricks")
    attrs = DatabricksResourceDetector(None).detect_attributes()
    assert attrs["databricks.mlflow.tracking.uri"] == "databricks"


def test_mlflow_partial_env_only_populates_present_keys(monkeypatch):
    monkeypatch.delenv("MLFLOW_EXPERIMENT_NAME", raising=False)
    monkeypatch.delenv("MLFLOW_RUN_ID", raising=False)
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    monkeypatch.setenv("MLFLOW_EXPERIMENT_ID", "42")

    attrs = DatabricksResourceDetector(None).detect_attributes()
    assert attrs["databricks.mlflow.experiment.id"] == "42"
    assert "databricks.mlflow.experiment.name" not in attrs
    assert "databricks.mlflow.run.id" not in attrs
    assert "databricks.mlflow.tracking.uri" not in attrs


def test_no_mlflow_env_means_no_mlflow_attrs(monkeypatch):
    for key in (
        "MLFLOW_EXPERIMENT_ID",
        "MLFLOW_EXPERIMENT_NAME",
        "MLFLOW_RUN_ID",
        "MLFLOW_TRACKING_URI",
    ):
        monkeypatch.delenv(key, raising=False)

    attrs = DatabricksResourceDetector(None).detect_attributes()
    for key in list(attrs):
        assert not key.startswith("databricks.mlflow."), (key, attrs[key])
