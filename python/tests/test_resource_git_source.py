"""Tests for git-source job metadata on the resource.

Databricks sets ``DATABRICKS_GIT_*`` env vars on task processes when a job
task sources its notebook/python file from a git repo. Surfacing these as
resource attributes lets operators correlate telemetry back to the exact
commit/branch that was running.
"""

from pyspark_otel.resource import DatabricksResourceDetector


def test_git_source_env_mapped_to_resource(monkeypatch):
    monkeypatch.setenv("DATABRICKS_GIT_URL", "https://github.com/acme/repo")
    monkeypatch.setenv("DATABRICKS_GIT_PROVIDER", "gitHub")
    monkeypatch.setenv("DATABRICKS_GIT_COMMIT", "deadbeefcafebabe0123456789abcdef01234567")
    monkeypatch.setenv("DATABRICKS_GIT_BRANCH", "main")
    monkeypatch.setenv("DATABRICKS_GIT_REFERENCE", "refs/heads/main")
    monkeypatch.setenv("DATABRICKS_GIT_REFERENCE_TYPE", "branch")

    attrs = DatabricksResourceDetector(None).detect_attributes()
    assert attrs["databricks.git.url"] == "https://github.com/acme/repo"
    assert attrs["databricks.git.provider"] == "gitHub"
    assert attrs["databricks.git.commit"] == "deadbeefcafebabe0123456789abcdef01234567"
    assert attrs["databricks.git.branch"] == "main"
    assert attrs["databricks.git.reference"] == "refs/heads/main"
    assert attrs["databricks.git.reference.type"] == "branch"


def test_git_source_url_redacts_embedded_credentials(monkeypatch):
    monkeypatch.setenv(
        "DATABRICKS_GIT_URL",
        "https://user:password@github.com/acme/repo?token=secret-token&branch=main",
    )

    attrs = DatabricksResourceDetector(None).detect_attributes()

    assert attrs["databricks.git.url"].startswith("https://[REDACTED]@github.com")
    assert "user:password" not in attrs["databricks.git.url"]
    assert "token=secret-token" not in attrs["databricks.git.url"]
    assert "branch=main" in attrs["databricks.git.url"]


def test_git_source_tag_instead_of_branch(monkeypatch):
    for key in ("DATABRICKS_GIT_BRANCH",):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("DATABRICKS_GIT_URL", "https://github.com/acme/repo")
    monkeypatch.setenv("DATABRICKS_GIT_TAG", "v1.2.3")
    monkeypatch.setenv("DATABRICKS_GIT_REFERENCE", "refs/tags/v1.2.3")
    monkeypatch.setenv("DATABRICKS_GIT_REFERENCE_TYPE", "tag")

    attrs = DatabricksResourceDetector(None).detect_attributes()
    assert attrs["databricks.git.tag"] == "v1.2.3"
    assert attrs["databricks.git.reference.type"] == "tag"
    assert "databricks.git.branch" not in attrs


def test_no_git_env_means_no_git_attrs(monkeypatch):
    for key in (
        "DATABRICKS_GIT_URL",
        "DATABRICKS_GIT_PROVIDER",
        "DATABRICKS_GIT_COMMIT",
        "DATABRICKS_GIT_BRANCH",
        "DATABRICKS_GIT_TAG",
        "DATABRICKS_GIT_REFERENCE",
        "DATABRICKS_GIT_REFERENCE_TYPE",
    ):
        monkeypatch.delenv(key, raising=False)

    attrs = DatabricksResourceDetector(None).detect_attributes()
    for key in list(attrs):
        assert not key.startswith("databricks.git."), (key, attrs[key])
