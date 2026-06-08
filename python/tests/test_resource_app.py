"""Tests for ``DatabricksAppResourceDetector``.

Databricks Apps run user code (Streamlit, Flask, Gradio, Node...) inside a
managed Databricks-hosted container with a per-app service principal. The
runtime exposes identity/config as ``DATABRICKS_APP_*`` env vars. This
detector lifts them into an OTel ``Resource`` so that in-app telemetry
carries first-class Databricks surface identity (matching the shape of
``DatabricksModelServingResourceDetector``).

The ``DatabricksResourceDetector`` (general detector) should also opportunistically
pick up app attrs when it sees the app marker env vars — mirroring the way
``DatabricksModelServingResourceDetector`` is folded in via ``force=False``.
"""

import pytest


def test_general_detector_is_resource_detector_and_returns_resource_directly(monkeypatch):
    from opentelemetry.sdk.resources import Resource, ResourceDetector

    from pyspark_otel.resource import DatabricksResourceDetector

    monkeypatch.setenv("DATABRICKS_APP_NAME", "midas")
    monkeypatch.setattr(
        Resource,
        "create",
        staticmethod(lambda attrs=None: pytest.fail("detect() called Resource.create")),
    )

    detector = DatabricksResourceDetector(None)
    resource = detector.detect()

    assert isinstance(detector, ResourceDetector)
    assert isinstance(resource, Resource)
    assert resource.attributes["databricks.app.name"] == "midas"


def test_app_detector_uses_databricks_workspace_keys(monkeypatch):
    from pyspark_otel.resource import DatabricksAppResourceDetector

    monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com")
    monkeypatch.setenv("DATABRICKS_WORKSPACE_ID", "12345")
    monkeypatch.setenv("AWS_REGION", "us-west-2")

    attrs = DatabricksAppResourceDetector(
        app_name="midas",
        app_url="https://midas-7474659234251655.aws.databricksapps.com",
        app_port="8000",
        deployment_id="01f1262a156517a09229e4ef7df55c73",
        service_principal_client_id="9d8ed747-f0a2-4759-871a-48e41da1fa1e",
        oauth2_app_client_id="df9c6ce6-e9fb-48a2-9fc6-cdf8c818a306",
        workspace_host="workspace.example.com",
    ).detect_attributes()

    assert attrs["databricks.compute.type"] == "app"
    assert attrs["databricks.surface"] == "apps"
    assert attrs["service.name"] == "midas"
    assert attrs["databricks.app.name"] == "midas"
    assert attrs["databricks.app.url"] == "https://midas-7474659234251655.aws.databricksapps.com"
    assert attrs["databricks.app.port"] == "8000"
    assert attrs["databricks.app.deployment.id"] == "01f1262a156517a09229e4ef7df55c73"
    assert attrs["databricks.app.service_principal.client_id"] == "9d8ed747-f0a2-4759-871a-48e41da1fa1e"
    assert attrs["databricks.app.oauth2.client_id"] == "df9c6ce6-e9fb-48a2-9fc6-cdf8c818a306"
    assert attrs["databricks.workspace.id"] == "12345"
    assert attrs["databricks.workspace.url"] == "https://workspace.example.com"
    assert attrs["cloud.region"] == "us-west-2"


def test_app_detector_reads_env_when_args_omitted(monkeypatch):
    from pyspark_otel.resource import DatabricksAppResourceDetector

    monkeypatch.setenv("DATABRICKS_APP_NAME", "midas")
    monkeypatch.setenv("DATABRICKS_APP_URL", "https://midas.databricksapps.com")
    monkeypatch.setenv("DATABRICKS_APP_PORT", "8000")
    monkeypatch.setenv("DATABRICKS_APP_DEPLOYMENT_ID", "01f1262a156517a09229e4ef7df55c73")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "9d8ed747-f0a2-4759-871a-48e41da1fa1e")
    monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com")

    attrs = DatabricksAppResourceDetector().detect_attributes()

    assert attrs["databricks.surface"] == "apps"
    assert attrs["databricks.app.name"] == "midas"
    assert attrs["databricks.app.url"] == "https://midas.databricksapps.com"
    assert attrs["databricks.app.port"] == "8000"
    assert attrs["databricks.app.deployment.id"] == "01f1262a156517a09229e4ef7df55c73"
    assert attrs["databricks.app.service_principal.client_id"] == "9d8ed747-f0a2-4759-871a-48e41da1fa1e"
    assert attrs["service.name"] == "midas"


def test_general_detector_adds_app_attrs_only_with_marker(monkeypatch):
    from pyspark_otel.resource import DatabricksResourceDetector

    for key in (
        "DATABRICKS_APP_NAME",
        "DATABRICKS_APP_URL",
        "DATABRICKS_APP_PORT",
        "DATABRICKS_APP_DEPLOYMENT_ID",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("DATABRICKS_HOST", "https://workspace.example.com")

    attrs = DatabricksResourceDetector(None).detect_attributes()
    assert "databricks.surface" not in attrs
    assert "databricks.app.name" not in attrs

    monkeypatch.setenv("DATABRICKS_APP_NAME", "midas")
    attrs = DatabricksResourceDetector(None).detect_attributes()
    assert attrs["databricks.app.name"] == "midas"
    assert attrs["databricks.compute.type"] == "app"
    assert attrs["databricks.surface"] == "apps"


def test_app_detector_empty_when_no_marker(monkeypatch):
    from pyspark_otel.resource import DatabricksAppResourceDetector

    for key in (
        "DATABRICKS_APP_NAME",
        "DATABRICKS_APP_URL",
        "DATABRICKS_APP_PORT",
        "DATABRICKS_APP_DEPLOYMENT_ID",
    ):
        monkeypatch.delenv(key, raising=False)

    attrs = DatabricksAppResourceDetector(force=False).detect_attributes()
    assert attrs == {}


def test_app_detector_force_returns_surface_marker(monkeypatch):
    from pyspark_otel.resource import DatabricksAppResourceDetector

    for key in (
        "DATABRICKS_APP_NAME",
        "DATABRICKS_APP_URL",
        "DATABRICKS_APP_PORT",
        "DATABRICKS_APP_DEPLOYMENT_ID",
    ):
        monkeypatch.delenv(key, raising=False)

    # force=True yields the surface marker even without env — parity with
    # DatabricksModelServingResourceDetector(force=True).
    attrs = DatabricksAppResourceDetector(force=True).detect_attributes()
    assert attrs["databricks.compute.type"] == "app"
    assert attrs["databricks.surface"] == "apps"


def test_app_detector_matches_real_runtime_env(monkeypatch):
    """Captures the actual env surface observed in the live ``midas`` app.

    Databricks Apps containers expose:
      - bare-hostname ``DATABRICKS_HOST`` (no scheme)
      - no ``DATABRICKS_APP_DEPLOYMENT_ID`` (only in ``apps get`` API)
      - no ``DATABRICKS_APP_OAUTH2_CLIENT_ID`` (only in ``apps get`` API)
      - no ``AWS_REGION`` / cloud-provider env vars

    The detector should still surface a useful attribute set: cloud provider
    inferred from the app URL, workspace URL normalized to include scheme,
    and workspace URL derived from bare-hostname ``DATABRICKS_HOST``.
    """
    from pyspark_otel.resource import DatabricksAppResourceDetector

    for key in (
        "DATABRICKS_APP_DEPLOYMENT_ID",
        "DATABRICKS_APP_OAUTH2_CLIENT_ID",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "DATABRICKS_CLOUD_REGION",
        "DATABRICKS_CLOUD_PROVIDER",
    ):
        monkeypatch.delenv(key, raising=False)

    monkeypatch.setenv("DATABRICKS_APP_NAME", "midas")
    monkeypatch.setenv("DATABRICKS_APP_PORT", "8000")
    monkeypatch.setenv("DATABRICKS_APP_URL", "https://midas-7474659234251655.aws.databricksapps.com")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "9d8ed747-f0a2-4759-871a-48e41da1fa1e")
    monkeypatch.setenv("DATABRICKS_HOST", "example-workspace.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_WORKSPACE_ID", "7474659234251655")

    attrs = DatabricksAppResourceDetector().detect_attributes()

    assert attrs["databricks.compute.type"] == "app"
    assert attrs["databricks.surface"] == "apps"
    assert attrs["databricks.app.name"] == "midas"
    assert attrs["databricks.app.url"] == "https://midas-7474659234251655.aws.databricksapps.com"
    assert attrs["databricks.app.port"] == "8000"
    assert attrs["databricks.app.service_principal.client_id"] == "9d8ed747-f0a2-4759-871a-48e41da1fa1e"
    assert attrs["databricks.workspace.id"] == "7474659234251655"
    # Scheme normalized even though DATABRICKS_HOST was bare hostname.
    assert attrs["databricks.workspace.url"] == "https://example-workspace.cloud.databricks.com"
    # Cloud provider inferred from the ``*.aws.databricksapps.com`` URL.
    assert attrs["cloud.provider"] == "aws"
    # Gaps are expected: deployment_id and oauth2 client id are not in env.
    assert "databricks.app.deployment.id" not in attrs
    assert "databricks.app.oauth2.client_id" not in attrs


@pytest.mark.parametrize(
    "url,expected_provider",
    [
        ("https://foo-123.aws.databricksapps.com", "aws"),
        ("https://foo-123.azure.databricksapps.com", "azure"),
        ("https://foo-123.gcp.databricksapps.com", "gcp"),
        ("https://foo-123.databricksapps.com", None),  # no provider token
        ("", None),
    ],
)
def test_app_detector_infers_cloud_provider_from_url(monkeypatch, url, expected_provider):
    from pyspark_otel.resource import DatabricksAppResourceDetector

    for key in ("AWS_REGION", "AWS_DEFAULT_REGION", "DATABRICKS_CLOUD_PROVIDER"):
        monkeypatch.delenv(key, raising=False)

    monkeypatch.setenv("DATABRICKS_APP_NAME", "foo")
    if url:
        monkeypatch.setenv("DATABRICKS_APP_URL", url)
    else:
        monkeypatch.delenv("DATABRICKS_APP_URL", raising=False)

    attrs = DatabricksAppResourceDetector().detect_attributes()
    if expected_provider is None:
        assert "cloud.provider" not in attrs
    else:
        assert attrs["cloud.provider"] == expected_provider


def test_app_detector_explicit_cloud_provider_env_wins(monkeypatch):
    """``DATABRICKS_CLOUD_PROVIDER`` beats URL inference."""
    from pyspark_otel.resource import DatabricksAppResourceDetector

    monkeypatch.setenv("DATABRICKS_APP_NAME", "foo")
    monkeypatch.setenv("DATABRICKS_APP_URL", "https://foo.aws.databricksapps.com")
    monkeypatch.setenv("DATABRICKS_CLOUD_PROVIDER", "gcp")

    attrs = DatabricksAppResourceDetector().detect_attributes()
    assert attrs["cloud.provider"] == "gcp"
