"""
Databricks pytester fixtures for OTel integration tests.

Requires:
- A pre-configured cluster with spark.extraListeners + the assembly JAR
- OTEL_TEST_CLUSTER_ID environment variable pointing to that cluster
- Databricks CLI profile configured (default: DEFAULT)
"""

import configparser
import json
import os
import subprocess
import time
from collections.abc import MutableMapping
from importlib.util import find_spec
from pathlib import Path

import pytest

from pyspark_otel._optional_deps import optional_dependency_skip_reason

pytest.importorskip(
    "databricks.sdk",
    reason=optional_dependency_skip_reason(
        "Databricks integration tests",
        extra="databricks",
        packages=("databricks-sdk",),
    ),
)
from databricks.sdk import WorkspaceClient

DEFAULT_PROFILE = "DEFAULT"


def _has_module(name: str) -> bool:
    try:
        return find_spec(name) is not None
    except ModuleNotFoundError:
        return False


_HAS_DATABRICKS_PYTESTER = _has_module("databricks.labs.pytester")


if not _HAS_DATABRICKS_PYTESTER:

    @pytest.fixture
    def spark():
        pytest.skip(
            optional_dependency_skip_reason(
                "Databricks spark fixture",
                extra="connect",
                packages=("databricks-labs-pytester",),
            )
        )

    @pytest.fixture
    def sql_fetch_all():
        pytest.skip(
            optional_dependency_skip_reason(
                "Databricks sql_fetch_all fixture",
                extra="connect",
                packages=("databricks-labs-pytester",),
            )
        )


def env_or_skip(var: str) -> str:
    """Return env var value or skip the test."""
    val = os.environ.get(var)
    if not val:
        pytest.skip(f"Environment variable {var} not set")
    return val


@pytest.fixture(scope="session")
def debug_env_name():
    return os.environ.get("DATABRICKS_CONFIG_PROFILE") or DEFAULT_PROFILE


@pytest.fixture
def debug_env(monkeypatch, debug_env_name) -> MutableMapping[str, str]:
    """
    Hydrate databricks-labs-pytester's env fixture from the CLI default profile.

    pytester constructs WorkspaceClient from explicit DATABRICKS_* env vars.
    Databricks CLI profile auth is enough for local development, but the
    upstream fixture does not translate a profile into those env vars.
    """
    profile = debug_env_name or DEFAULT_PROFILE
    profile_config = _read_databricks_profile(profile)

    host = os.environ.get("DATABRICKS_HOST") or profile_config.get("host")
    if host:
        monkeypatch.setenv("DATABRICKS_HOST", host)

    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", profile)

    cluster_id = os.environ.get("OTEL_TEST_CLUSTER_ID") or profile_config.get("cluster_id")
    if cluster_id and not os.environ.get("DATABRICKS_CLUSTER_ID"):
        monkeypatch.setenv("DATABRICKS_CLUSTER_ID", cluster_id)

    return os.environ


@pytest.fixture
def ws(debug_env: MutableMapping[str, str], product_info: tuple[str, str]) -> WorkspaceClient:
    """
    Build WorkspaceClient without writing CLI-minted access tokens into os.environ.
    """
    product_name, product_version = product_info
    profile = debug_env.get("DATABRICKS_CONFIG_PROFILE") or DEFAULT_PROFILE
    profile_config = _read_databricks_profile(profile)
    host = env_or_skip("DATABRICKS_HOST")

    token = debug_env.get("DATABRICKS_TOKEN") or profile_config.get("token")
    auth_type = debug_env.get("DATABRICKS_AUTH_TYPE")
    if not token and not _has_explicit_databricks_auth():
        token = _databricks_cli_token(profile)
        if token:
            auth_type = "pat"

    return WorkspaceClient(
        host=host,
        auth_type=auth_type,
        token=token or None,
        username=debug_env.get("DATABRICKS_USERNAME"),
        password=debug_env.get("DATABRICKS_PASSWORD"),
        client_id=debug_env.get("DATABRICKS_CLIENT_ID"),
        client_secret=debug_env.get("DATABRICKS_CLIENT_SECRET"),
        debug_truncate_bytes=debug_env.get("DATABRICKS_DEBUG_TRUNCATE_BYTES"),  # type: ignore[arg-type]
        debug_headers=debug_env.get("DATABRICKS_DEBUG_HEADERS"),  # type: ignore[arg-type]
        azure_client_id=debug_env.get("ARM_CLIENT_ID"),
        azure_tenant_id=debug_env.get("ARM_TENANT_ID"),
        azure_client_secret=debug_env.get("ARM_CLIENT_SECRET"),
        cluster_id=debug_env.get("DATABRICKS_CLUSTER_ID"),
        product=product_name,
        product_version=product_version,
    )


def _read_databricks_profile(profile: str) -> dict[str, str]:
    config_path = Path.home() / ".databrickscfg"
    parser = configparser.ConfigParser()
    parser.read(config_path)
    if profile == parser.default_section:
        return {key: value for key, value in parser.defaults().items() if value}
    if not parser.has_section(profile):
        return {}
    return {key: value for key, value in parser[profile].items() if value}


def _has_explicit_databricks_auth() -> bool:
    auth_keys = (
        "DATABRICKS_TOKEN",
        "DATABRICKS_USERNAME",
        "DATABRICKS_PASSWORD",
        "DATABRICKS_CLIENT_ID",
        "DATABRICKS_CLIENT_SECRET",
        "ARM_CLIENT_ID",
        "ARM_CLIENT_SECRET",
    )
    return any(os.environ.get(key) for key in auth_keys)


def _databricks_cli_token(profile: str) -> str:
    try:
        result = subprocess.run(
            ["databricks", "auth", "token", "--profile", profile, "--output", "json"],
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return ""

    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError:
        return ""
    return str(payload.get("access_token") or "")


@pytest.fixture
def cluster_id():
    """Pre-configured cluster with OtelSparkListener."""
    return env_or_skip("OTEL_TEST_CLUSTER_ID")


@pytest.fixture
def otel_table_names():
    """
    Fully-qualified table names for traces, logs, metrics.

    These must match the spark.otel.databricks.{traces,logs,metrics}.table
    values configured on the test cluster. The listener reads these at startup,
    so they cannot be overridden at runtime via spark.conf.set().
    """
    return {
        "traces": env_or_skip("OTEL_TEST_TRACES_TABLE"),
        "logs": env_or_skip("OTEL_TEST_LOGS_TABLE"),
        "metrics": env_or_skip("OTEL_TEST_METRICS_TABLE"),
    }


@pytest.fixture
def spark_with_otel(spark):
    """
    pytester spark fixture connected to the OTel-configured test cluster.

    The spark fixture comes from databricks-labs-pytester and provides a
    remote SparkSession connected to the test cluster. The OTel UC table
    routing is pre-configured on the cluster itself.
    """
    return spark


def wait_for_table(sql_fetch_all, table: str, min_rows: int = 1, timeout: int = 60):
    """Poll a UC table until it has at least min_rows rows, or timeout."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            rows = list(sql_fetch_all(f"SELECT COUNT(*) AS cnt FROM {table}"))
            if rows and rows[0]["cnt"] >= min_rows:
                return rows[0]["cnt"]
        except Exception:
            pass
        time.sleep(5)
    pytest.fail(f"Table {table} did not reach {min_rows} rows within {timeout}s")


def wait_for_query_rows(sql_fetch_all, query: str, min_rows: int = 1, timeout: int = 60, label: str = "query"):
    """Poll a SQL query until it returns at least min_rows rows, or timeout."""
    deadline = time.time() + timeout
    last_error = None
    while time.time() < deadline:
        try:
            rows = list(sql_fetch_all(query))
            if len(rows) >= min_rows:
                return rows
        except Exception as exc:
            last_error = exc
        time.sleep(5)

    if last_error is not None:
        pytest.fail(f"{label} did not reach {min_rows} rows within {timeout}s; last error: {last_error}")
    pytest.fail(f"{label} did not reach {min_rows} rows within {timeout}s")
