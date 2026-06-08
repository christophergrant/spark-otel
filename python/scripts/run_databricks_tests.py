#!/usr/bin/env python3
"""Run live Databricks integration tests in an isolated uv environment.

Auto mode runs serverless/Connect tests when Classic cluster/table env vars are
missing. Use ``--require-classic`` or ``--release-gate`` for a full gate that
fails instead of skipping Classic coverage.
"""

from __future__ import annotations

import argparse
import configparser
import os
import shutil
import subprocess
import sys
from pathlib import Path
from shlex import quote

CLASSIC_ENV_VARS = (
    "OTEL_TEST_CLUSTER_ID",
    "DATABRICKS_WAREHOUSE_ID",
    "OTEL_TEST_TRACES_TABLE",
    "OTEL_TEST_LOGS_TABLE",
    "OTEL_TEST_METRICS_TABLE",
)
COMPUTE_MODE_TARGETS = {
    "classic": (
        "tests/databricks/test_listener_e2e.py",
        "tests/databricks/test_python_e2e.py",
        "tests/databricks/test_udf_api_e2e.py",
    ),
    "connect": (
        "tests/databricks/test_connect_classic_e2e.py",
    ),
    "serverless": (
        "tests/databricks/test_connect_integration.py",
    ),
}
COMPUTE_MODE_TARGETS["all"] = (
    *COMPUTE_MODE_TARGETS["classic"],
    *COMPUTE_MODE_TARGETS["connect"],
    *COMPUTE_MODE_TARGETS["serverless"],
)
CLASSIC_COMPUTE_MODES = {"classic", "connect", "all"}

DEFAULT_PROFILE = "DEFAULT"


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    project_dir = Path(__file__).resolve().parents[1]

    try:
        profile = _resolve_profile(args.profile)
        profile_config = _read_databricks_profile(profile)
        _validate_profile(profile, profile_config)
        if not args.dry_run and not args.skip_auth_check:
            _validate_cli_auth(profile)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    env = os.environ.copy()
    env["DATABRICKS_CONFIG_PROFILE"] = profile
    _apply_profile_env_defaults(env, profile_config)
    _apply_python_otel_export_defaults(env)

    missing_classic = [name for name in CLASSIC_ENV_VARS if not env.get(name)]
    requires_classic = args.require_classic or args.compute_mode in CLASSIC_COMPUTE_MODES
    if args.compute_mode == "auto":
        mode = "full classic+serverless" if not missing_classic else "serverless-only"
    else:
        mode = args.compute_mode

    print(f"Databricks profile: {profile}", flush=True)
    print(f"Test mode: {mode}", flush=True)
    if missing_classic:
        print("Classic cluster/table tests will skip; missing: " + ", ".join(missing_classic), flush=True)
        if requires_classic:
            print(
                "error: full Databricks release gate requires Classic cluster/table env vars: "
                + ", ".join(missing_classic),
                file=sys.stderr,
                flush=True,
            )
            return 2

    command = [
        _uv_executable(),
        "run",
        "--project",
        str(project_dir),
        "--isolated",
        "--no-default-groups",
        "--group",
        "databricks",
        "python",
        "-m",
        "pytest",
        "-o",
        "addopts=",
        "-m",
        "databricks",
    ]
    if not _has_explicit_pytest_target(args.pytest_args, project_dir):
        if args.compute_mode == "auto":
            command.append("tests/databricks")
        else:
            command.extend(COMPUTE_MODE_TARGETS[args.compute_mode])
    command.extend(args.pytest_args)

    print("Command: " + _shell_join(command), flush=True)
    if args.dry_run:
        return 0

    return subprocess.call(command, cwd=project_dir, env=env)


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run Databricks integration tests with uv's isolated databricks dependency group.",
    )
    parser.add_argument(
        "--profile",
        help="Databricks CLI profile to use. Defaults to DATABRICKS_CONFIG_PROFILE, then DEFAULT.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate environment and print the pytest command without running it.",
    )
    parser.add_argument(
        "--skip-auth-check",
        action="store_true",
        help="Skip the Databricks CLI current-user check before running pytest.",
    )
    parser.add_argument(
        "--require-classic",
        "--release-gate",
        dest="require_classic",
        action="store_true",
        help=(
            "Fail instead of running serverless-only when OTEL_TEST_CLUSTER_ID, DATABRICKS_WAREHOUSE_ID, "
            "and OTEL_TEST_*_TABLE "
            "are not set. Use this for release gates."
        ),
    )
    parser.add_argument(
        "--compute-mode",
        choices=("auto", "classic", "connect", "serverless", "all"),
        default="auto",
        help=(
            "Select the Databricks test slice. 'classic' and 'connect' require the "
            "OTel-configured Classic cluster/table env vars; 'serverless' runs Python-only Connect tests."
        ),
    )
    parser.add_argument(
        "pytest_args",
        nargs=argparse.REMAINDER,
        help="Extra arguments appended to pytest. Prefix with -- before pytest options.",
    )
    args = parser.parse_args(argv)
    if args.pytest_args[:1] == ["--"]:
        args.pytest_args = args.pytest_args[1:]
    return args


def _resolve_profile(explicit_profile: str | None) -> str:
    return explicit_profile or os.environ.get("DATABRICKS_CONFIG_PROFILE") or DEFAULT_PROFILE


def _read_databricks_profile(profile: str) -> dict[str, str]:
    config_path = Path.home() / ".databrickscfg"
    parser = configparser.ConfigParser()
    parser.read(config_path)
    if profile == parser.default_section:
        return {key: value for key, value in parser.defaults().items() if value}
    if not parser.has_section(profile):
        return {}
    return {key: value for key, value in parser[profile].items() if value}


def _validate_profile(profile: str, profile_config: dict[str, str]) -> None:
    if not profile_config:
        raise ValueError(f"profile {profile!r} was not found in ~/.databrickscfg")
    if not (os.environ.get("DATABRICKS_HOST") or profile_config.get("host")):
        raise ValueError(f"profile {profile!r} does not define host and DATABRICKS_HOST is unset")
    if shutil.which(_uv_executable()) is None:
        raise ValueError("uv was not found on PATH")
    if shutil.which("databricks") is None:
        raise ValueError("databricks CLI was not found on PATH")


def _validate_cli_auth(profile: str) -> None:
    result = subprocess.run(
        ["databricks", "current-user", "me", "--profile", profile],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise ValueError(f"profile {profile!r} failed Databricks CLI auth check: {detail}")


def _apply_python_otel_export_defaults(env: dict[str, str]) -> None:
    """Route Python-side Classic/Connect spans to the same UC tables as JVM spans."""
    table_env = {
        "PYSPARK_OTEL_DATABRICKS_TRACES_TABLE": "OTEL_TEST_TRACES_TABLE",
        "PYSPARK_OTEL_DATABRICKS_LOGS_TABLE": "OTEL_TEST_LOGS_TABLE",
        "PYSPARK_OTEL_DATABRICKS_METRICS_TABLE": "OTEL_TEST_METRICS_TABLE",
    }
    for pyspark_key, test_key in table_env.items():
        if env.get(test_key) and not env.get(pyspark_key):
            env[pyspark_key] = env[test_key]

    if not env.get("PYSPARK_OTEL_DATABRICKS_DESTINATION"):
        destination = _common_catalog_schema(
            env.get("OTEL_TEST_TRACES_TABLE", ""),
            env.get("OTEL_TEST_LOGS_TABLE", ""),
            env.get("OTEL_TEST_METRICS_TABLE", ""),
        )
        if destination:
            env["PYSPARK_OTEL_DATABRICKS_DESTINATION"] = destination

    host = (env.get("DATABRICKS_HOST") or "").rstrip("/")
    if host and not env.get("PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT"):
        env["PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT"] = f"{host}/api/2.0/otel"
    env.setdefault("PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")


def _common_catalog_schema(*tables: str) -> str:
    prefixes = set()
    for table in tables:
        parts = str(table or "").split(".")
        if len(parts) != 3 or not all(parts):
            return ""
        prefixes.add(".".join(parts[:2]))
    if len(prefixes) != 1:
        return ""
    return next(iter(prefixes))


def _apply_profile_env_defaults(env: dict[str, str], profile_config: dict[str, str]) -> None:
    host = profile_config.get("host")
    if host and not env.get("DATABRICKS_HOST"):
        env["DATABRICKS_HOST"] = host

    mappings = {
        "OTEL_TEST_CLUSTER_ID": ("otel_test_cluster_id", "cluster_id"),
        "DATABRICKS_WAREHOUSE_ID": ("databricks_warehouse_id", "warehouse_id"),
        "OTEL_TEST_TRACES_TABLE": ("otel_test_traces_table", "traces_table"),
        "OTEL_TEST_LOGS_TABLE": ("otel_test_logs_table", "logs_table"),
        "OTEL_TEST_METRICS_TABLE": ("otel_test_metrics_table", "metrics_table"),
    }
    for env_name, profile_keys in mappings.items():
        if env.get(env_name):
            continue
        for key in profile_keys:
            value = profile_config.get(key)
            if value:
                env[env_name] = value
                break


def _has_explicit_pytest_target(pytest_args: list[str], project_dir: Path) -> bool:
    for arg in pytest_args:
        if not arg or arg.startswith("-"):
            continue
        target = arg.split("::", 1)[0]
        if target.startswith("tests/") or (project_dir / target).exists():
            return True
    return False


def _uv_executable() -> str:
    return os.environ.get("UV", "uv")


def _shell_join(command: list[str]) -> str:
    return " ".join(quote(part) for part in command)


if __name__ == "__main__":
    raise SystemExit(main())
