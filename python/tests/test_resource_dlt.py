"""Tests for DLT (SDP) resource attribute detection.

DLT pipelines set ``pipelines.*`` keys in SparkConf. The resource detector
should lift these into ``databricks.pipeline.*`` attributes so that every
span/metric/log emitted from a DLT runtime carries the pipeline identity
regardless of whether ``pyspark_otel.sdp`` instrumentation is active.
"""

from unittest.mock import MagicMock

from pyspark_otel.resource import DatabricksResourceDetector


def _make_spark(values: dict[str, str]):
    spark = MagicMock()

    def _get(key):
        if key in values:
            return values[key]
        raise Exception(f"not set: {key}")

    spark.conf.get.side_effect = _get
    return spark


def test_dlt_pipeline_id_becomes_resource_attr():
    spark = _make_spark({"pipelines.id": "abc-123-def"})
    attrs = DatabricksResourceDetector(spark).detect_attributes()
    assert attrs["databricks.pipeline.id"] == "abc-123-def"


def test_dlt_pipeline_full_conf_keys_mapped():
    spark = _make_spark(
        {
            "pipelines.id": "pipe-001",
            "pipelines.catalog": "main",
            "pipelines.schema": "dlt_demo",
            "pipelines.target": "dlt_demo_target",
            "pipelines.channel": "PREVIEW",
            "pipelines.pipelineType": "WORKSPACE",
            "pipelines.dbrVersion": "16.2",
            "pipelines.cloud": "aws",
        }
    )
    attrs = DatabricksResourceDetector(spark).detect_attributes()
    assert attrs["databricks.pipeline.id"] == "pipe-001"
    assert attrs["databricks.pipeline.catalog"] == "main"
    assert attrs["databricks.pipeline.schema"] == "dlt_demo"
    assert attrs["databricks.pipeline.target"] == "dlt_demo_target"
    assert attrs["databricks.pipeline.channel"] == "PREVIEW"
    assert attrs["databricks.pipeline.type"] == "WORKSPACE"
    # pipelines.dbrVersion/cloud already flow through existing mappings
    assert attrs["databricks.runtime.version"] == "16.2"
    assert attrs["cloud.provider"] == "aws"


def test_dlt_update_id_from_env(monkeypatch):
    monkeypatch.setenv("DATABRICKS_PIPELINE_UPDATE_ID", "update-42")
    spark = _make_spark({"pipelines.id": "pipe-001"})
    attrs = DatabricksResourceDetector(spark).detect_attributes()
    assert attrs["databricks.pipeline.update.id"] == "update-42"


def test_non_dlt_compute_has_no_pipeline_attrs(monkeypatch):
    monkeypatch.delenv("DATABRICKS_PIPELINE_UPDATE_ID", raising=False)
    spark = _make_spark({"spark.databricks.clusterUsageTags.clusterId": "1234-abcd"})
    attrs = DatabricksResourceDetector(spark).detect_attributes()
    assert "databricks.pipeline.id" not in attrs
    assert "databricks.pipeline.catalog" not in attrs
    assert "databricks.pipeline.update.id" not in attrs


def test_dlt_compute_type_still_dlt_pipeline():
    spark = _make_spark({"pipelines.id": "pipe-xyz"})
    attrs = DatabricksResourceDetector(spark).detect_attributes()
    # Existing behavior must not regress.
    assert attrs["databricks.compute.type"] == "dlt_pipeline"
    assert attrs["databricks.surface"] == "sdp"
