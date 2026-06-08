#!/usr/bin/env python3
"""Report local readiness for the pyspark-otel compute validation matrix."""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class MatrixEntry:
    compute: str
    instrumentation: str
    artifact: str
    command: tuple[str, ...]
    dependencies: tuple[str, ...] = ()
    env: tuple[str, ...] = ()
    live: bool = False


MATRIX: tuple[MatrixEntry, ...] = (
    MatrixEntry(
        compute="unit",
        instrumentation="Pure Python unit contracts",
        artifact="source tree",
        command=("python", "-m", "pytest", "-q"),
    ),
    MatrixEntry(
        compute="local-oss-spark",
        instrumentation="Python auto instrumentation on local PySpark",
        artifact="pip package",
        command=(
            "python",
            "-m",
            "pytest",
            "tests/test_local_integration.py",
            "-q",
            "-rs",
            "-o",
            "addopts=",
            "-m",
            "integration",
        ),
        dependencies=("pyspark",),
    ),
    MatrixEntry(
        compute="classic",
        instrumentation="Scala SparkListener plus Python context propagation",
        artifact="JVM assembly JAR + pip package",
        command=("python", "scripts/run_databricks_tests.py", "--compute-mode", "classic", "--require-classic"),
        dependencies=("databricks.sdk", "databricks.labs.pytester"),
        env=(
            "DATABRICKS_HOST",
            "OTEL_TEST_CLUSTER_ID",
            "DATABRICKS_WAREHOUSE_ID",
            "OTEL_TEST_TRACES_TABLE",
            "OTEL_TEST_LOGS_TABLE",
            "OTEL_TEST_METRICS_TABLE",
        ),
        live=True,
    ),
    MatrixEntry(
        compute="connect",
        instrumentation="Python Spark Connect gRPC interceptor",
        artifact="pip package",
        command=("python", "scripts/run_databricks_tests.py", "--compute-mode", "connect", "--require-classic"),
        dependencies=("databricks.connect", "databricks.sdk", "databricks.labs.pytester"),
        env=("DATABRICKS_HOST", "OTEL_TEST_CLUSTER_ID"),
        live=True,
    ),
    MatrixEntry(
        compute="serverless",
        instrumentation="Python Spark Connect gRPC interceptor on Databricks Serverless",
        artifact="pip package + optional startup wheel",
        command=("python", "scripts/run_databricks_tests.py", "--compute-mode", "serverless"),
        dependencies=("databricks.connect", "databricks.sdk"),
        env=("DATABRICKS_HOST",),
        live=True,
    ),
    MatrixEntry(
        compute="sdp",
        instrumentation="Python SDP event hook plus optional streaming listener",
        artifact="pip package",
        command=("python", "../scripts/run_serverless_release_gate.py", "--gates", "sdp"),
        dependencies=("databricks.sdk",),
        env=("DATABRICKS_HOST", "OTEL_TEST_CATALOG", "OTEL_TEST_SCHEMA"),
        live=True,
    ),
)


def _has_module(name: str) -> bool:
    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ModuleNotFoundError, ValueError):
        return False


def build_report(repo_dir: Path) -> dict[str, object]:
    rows = []
    for entry in MATRIX:
        missing_dependencies = [name for name in entry.dependencies if not _has_module(name)]
        missing_env = [name for name in entry.env if not os.environ.get(name)]
        command_exists = _command_target_exists(repo_dir, entry.command)
        status = "ready"
        if missing_dependencies or missing_env or not command_exists:
            status = "unavailable"
        rows.append(
            {
                "compute": entry.compute,
                "instrumentation": entry.instrumentation,
                "artifact": entry.artifact,
                "status": status,
                "live": entry.live,
                "command": list(entry.command),
                "missing_dependencies": missing_dependencies,
                "missing_env": missing_env,
                "command_target_exists": command_exists,
            }
        )
    return {"schema_version": 1, "matrix": rows}


def _command_target_exists(repo_dir: Path, command: tuple[str, ...]) -> bool:
    if len(command) < 2:
        return True
    for part in command:
        if part.endswith(".py") or part.endswith(".sh"):
            return (repo_dir / part).exists()
    return True


def _print_markdown(report: dict[str, object]) -> None:
    print("| Compute | Status | Live | Instrumentation | Command | Missing |")
    print("| --- | --- | --- | --- | --- | --- |")
    for row in report["matrix"]:
        missing = [*row["missing_dependencies"], *row["missing_env"]]
        print(
            "| {compute} | {status} | {live} | {instrumentation} | `{command}` | {missing} |".format(
                compute=row["compute"],
                status=row["status"],
                live="yes" if row["live"] else "no",
                instrumentation=row["instrumentation"],
                command=" ".join(row["command"]),
                missing=", ".join(missing) or "-",
            )
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="Emit machine-readable JSON.")
    args = parser.parse_args(argv)

    repo_dir = Path(__file__).resolve().parents[1]
    report = build_report(repo_dir)
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        _print_markdown(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
