#!/usr/bin/env python3
"""Build, upload, deploy, and run the serverless release gate."""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
PYTHON_DIR = REPO_ROOT / "python"
BUNDLE_DIR = PYTHON_DIR / "release_gate"
STARTUP_PACKAGE_DIR = PYTHON_DIR / "packages" / "databricks_serverless_startup"
WORKLOAD_PACKAGE_DIR = PYTHON_DIR / "packages" / "release_gate_workloads"
JVM_LISTENER_JAR = REPO_ROOT / "jvm" / "target" / "scala-2.13" / "otel-spark-listener-assembly.jar"
CLASSIC_INIT_SCRIPT = BUNDLE_DIR / "src" / "init_classic_jvm.sh"
CLASSIC_AUTH_CLIENT_ID_KEY = "classic-oauth-client-id"
CLASSIC_AUTH_CLIENT_SECRET_KEY = "classic-oauth-client-secret"

_IDENTIFIER_RE = re.compile(r"[^A-Za-z0-9_]+")


def _run(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    check: bool = True,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    rendered = " ".join(cmd)
    print(f"[release-gate] {rendered}")
    result = subprocess.run(
        cmd,
        cwd=str(cwd) if cwd is not None else None,
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    if result.stdout.strip():
        print(result.stdout.strip())
    if result.returncode != 0 and result.stderr.strip():
        print(result.stderr.strip(), file=sys.stderr)
    if check and result.returncode != 0:
        raise RuntimeError(f"Command failed ({result.returncode}): {rendered}")
    return result


def _allow_already_exists(cmd: list[str]) -> None:
    result = _run(cmd, check=False)
    if result.returncode == 0:
        return
    text = f"{result.stdout}\n{result.stderr}".lower()
    if "already exists" in text or "resource_already_exists" in text:
        return
    raise RuntimeError(f"Command failed: {' '.join(cmd)}")


def _profile_args(profile: str) -> list[str]:
    return ["--profile", profile] if profile else []


def _latest_wheel(pattern: str) -> Path:
    matches = sorted(PYTHON_DIR.glob(pattern))
    if not matches:
        raise FileNotFoundError(f"No wheel matched {pattern!r}")
    return max(matches, key=lambda path: path.stat().st_mtime)


def _latest_jvm_listener_jar() -> Path:
    if not JVM_LISTENER_JAR.exists():
        raise FileNotFoundError(f"No JVM listener assembly JAR found at {JVM_LISTENER_JAR}")
    return JVM_LISTENER_JAR


def _sanitize_identifier(value: str, *, default: str) -> str:
    cleaned = _IDENTIFIER_RE.sub("_", value).strip("_").lower()
    return cleaned[:63] or default


def _bundle_var_args(values: dict[str, str]) -> list[str]:
    args: list[str] = []
    for key, value in values.items():
        args.extend(["--var", f"{key}={value}"])
    return args


def _bundle_target_args(target: str) -> list[str]:
    return ["--target", target] if target else []


def _bundle_env() -> dict[str, str]:
    env = os.environ.copy()
    env.setdefault("DATABRICKS_BUNDLE_ENGINE", "direct")
    return env


def _databricks_auth_env(profile: str) -> dict[str, str]:
    cmd = ["databricks", "auth", "env", "--output", "json", *_profile_args(profile)]
    result = subprocess.run(cmd, check=False, capture_output=True, text=True)
    if result.returncode != 0:
        stderr = result.stderr.strip()
        raise RuntimeError(f"Could not resolve Databricks CLI auth env: {stderr}")
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Could not parse Databricks CLI auth env output") from exc
    env = payload.get("env", {})
    if not isinstance(env, dict):
        raise RuntimeError("Databricks CLI auth env output did not contain an env object")
    return {str(key): str(value) for key, value in env.items()}


def _databricks_host_from_auth_env(profile: str) -> str:
    host = _databricks_auth_env(profile).get("DATABRICKS_HOST", "").strip()
    if not host:
        raise RuntimeError("Could not resolve DATABRICKS_HOST from Databricks CLI auth env")
    return host.rstrip("/")


def _workspace_otlp_endpoint(profile: str) -> str:
    host = str(os.getenv("DATABRICKS_HOST", "")).strip().rstrip("/")
    if not host:
        host = _databricks_host_from_auth_env(profile)
    return f"{host}/api/2.0/otel"


def _workspace_user_name(profile: str) -> str:
    result = _run(["databricks", "current-user", "me", "--output", "json", *_profile_args(profile)])
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Could not parse Databricks current-user output") from exc
    user_name = str(payload.get("userName", "")).strip()
    if not user_name:
        raise RuntimeError("Databricks current-user output did not contain userName")
    return user_name


def _secret_reference(scope: str, key: str) -> str:
    return f"{{{{secrets/{scope}/{key}}}}}"


def _put_secret(*, profile: str, scope: str, key: str, value: str) -> None:
    cmd = ["databricks", "secrets", "put-secret", scope, key, *_profile_args(profile)]
    result = subprocess.run(cmd, input=value, check=False, capture_output=True, text=True)
    if result.returncode != 0:
        stderr = result.stderr.strip()
        raise RuntimeError(f"Could not write Databricks secret {scope}/{key}: {stderr}")


def _sync_classic_auth_secrets(*, profile: str, scope: str) -> tuple[str, str]:
    env = _databricks_auth_env(profile)
    client_id = env.get("DATABRICKS_CLIENT_ID", "").strip()
    client_secret = env.get("DATABRICKS_CLIENT_SECRET", "").strip()
    if not client_id or not client_secret:
        raise RuntimeError(
            "Classic JVM E2E needs OAuth client credentials. Configure a Databricks CLI "
            "profile with DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET, or pass "
            "--classic-auth-client-id-ref and --classic-auth-client-secret-ref."
        )
    _allow_already_exists(["databricks", "secrets", "create-scope", scope, *_profile_args(profile)])
    _put_secret(profile=profile, scope=scope, key=CLASSIC_AUTH_CLIENT_ID_KEY, value=client_id)
    _put_secret(profile=profile, scope=scope, key=CLASSIC_AUTH_CLIENT_SECRET_KEY, value=client_secret)
    return (
        _secret_reference(scope, CLASSIC_AUTH_CLIENT_ID_KEY),
        _secret_reference(scope, CLASSIC_AUTH_CLIENT_SECRET_KEY),
    )


def _build_env(startup_config: dict[str, object] | None = None) -> dict[str, str]:
    env = os.environ.copy()
    env.setdefault("UV_NATIVE_TLS", "false")
    if startup_config is not None:
        env["PYSPARK_OTEL_SERVERLESS_STARTUP_BUILD_CONFIG_JSON"] = json.dumps(
            startup_config,
            sort_keys=True,
        )
    return env


def _parse_gates(raw_value: str) -> tuple[str, ...]:
    core_gates = ("serverless", "serverless-forked", "simplest", "pure-autostart", "sdp")
    allowed = (*core_gates, "cloudwatch")
    requested = [
        value.strip().lower()
        for value in raw_value.replace(";", ",").split(",")
        if value.strip()
    ]
    if not requested:
        return ("serverless",)
    if "all" in requested:
        return core_gates

    unknown = sorted(set(requested) - set(allowed))
    if unknown:
        raise ValueError(f"Unknown gate(s): {', '.join(unknown)}. Expected one of: {', '.join(allowed)}, all")
    return tuple(dict.fromkeys(requested))


def _release_gate_job_params(args: argparse.Namespace, *, schema_name: str, release_id: str) -> dict[str, str]:
    job_params = {
        "catalog": args.catalog,
        "schema": schema_name,
        "traces_table": "otel_spans_release_gate_v2",
        "logs_table": "otel_logs_release_gate_v2",
        "metrics_table": "otel_metrics_release_gate_v2",
        "release_id": release_id,
        "verify_timeout_seconds": str(args.verify_timeout_seconds),
        "verify_poll_seconds": str(args.verify_poll_seconds),
        "fail_fast_max_seconds": str(args.fail_fast_max_seconds),
        "cleanup_on_success": "true" if args.cleanup_on_success else "false",
    }
    if args.external_endpoint.strip():
        job_params["external_endpoint"] = args.external_endpoint.strip()
    if args.external_protocol.strip():
        job_params["external_protocol"] = args.external_protocol.strip()
    return job_params


def _cloudwatch_gate_job_params(args: argparse.Namespace, *, schema_name: str, release_id: str) -> dict[str, str]:
    service_credential = str(args.cloudwatch_service_credential or "").strip()
    if not service_credential:
        raise RuntimeError("--cloudwatch-service-credential is required for --gates cloudwatch")
    log_stream = str(args.cloudwatch_log_stream or "").strip() or f"release-gate-{release_id}"
    job_params = _release_gate_job_params(args, schema_name=schema_name, release_id=release_id)
    job_params.update(
        {
            "cloudwatch_service_credential": service_credential,
            "cloudwatch_region": str(args.cloudwatch_region or "").strip() or "us-west-2",
            "cloudwatch_log_group": str(args.cloudwatch_log_group or "").strip()
            or "/databricks/pyspark-otel/aws-sandbox",
            "cloudwatch_log_stream": log_stream,
        }
    )
    return job_params


def _cloudwatch_workspace_dir(*, profile: str, bundle_target: str, release_id: str) -> str:
    user_name = _workspace_user_name(profile)
    target = _sanitize_identifier(bundle_target or "direct", default="direct")
    return f"/Workspace/Users/{user_name}/.bundle/pyspark-otel-serverless-release-gate/{target}/cloudwatch-{release_id}"


def _stage_cloudwatch_notebooks(*, profile: str, workspace_dir: str) -> None:
    src_dir = f"{workspace_dir}/src"
    _run(["databricks", "workspace", "mkdirs", src_dir, *_profile_args(profile)])
    notebook_targets = {
        "gate_common.py": "gate_common",
        "15_cloudwatch_logs.py": "15_cloudwatch_logs.py",
    }
    for filename, target_name in notebook_targets.items():
        _run(
            [
                "databricks",
                "workspace",
                "import",
                f"{src_dir}/{target_name}",
                "--file",
                str(BUNDLE_DIR / "src" / filename),
                "--format",
                "SOURCE",
                "--language",
                "PYTHON",
                "--overwrite",
                *_profile_args(profile),
            ]
        )


def _cloudwatch_submit_payload(
    *,
    workspace_dir: str,
    artifact_volume_path: str,
    pyspark_wheel_name: str,
    params: dict[str, str],
) -> dict[str, object]:
    return {
        "run_name": f"[pyspark-otel] CloudWatch Logs Check {params['release_id']}",
        "tasks": [
            {
                "task_key": "cloudwatch_logs",
                "notebook_task": {
                    "notebook_path": f"{workspace_dir}/src/15_cloudwatch_logs.py",
                    "base_parameters": params,
                },
                "environment_key": "serverless_cloudwatch",
            }
        ],
        "environments": [
            {
                "environment_key": "serverless_cloudwatch",
                "spec": {
                    "client": "4",
                    "dependencies": [
                        f"{artifact_volume_path.rstrip('/')}/{pyspark_wheel_name}",
                        "opentelemetry-exporter-otlp-proto-http",
                        "boto3>=1.34,<2",
                    ],
                },
            }
        ],
    }


def _submit_cloudwatch_gate(
    *,
    profile: str,
    workspace_dir: str,
    artifact_volume_path: str,
    pyspark_wheel: Path,
    params: dict[str, str],
) -> None:
    payload = _cloudwatch_submit_payload(
        workspace_dir=workspace_dir,
        artifact_volume_path=artifact_volume_path,
        pyspark_wheel_name=pyspark_wheel.name,
        params=params,
    )
    _run(
        [
            "databricks",
            "jobs",
            "submit",
            *_profile_args(profile),
            "--timeout",
            "30m",
            "--json",
            json.dumps(payload, sort_keys=True),
        ]
    )


def _simplest_gate_job_params(args: argparse.Namespace, *, schema_name: str, release_id: str) -> dict[str, str]:
    job_params = _release_gate_job_params(args, schema_name=schema_name, release_id=release_id)
    job_params.update(
        {
            "traces_table": "otel_spans",
            "logs_table": "otel_logs",
            "metrics_table": "otel_metrics",
        }
    )
    return job_params


def _pure_autostart_startup_config(
    args: argparse.Namespace,
    *,
    schema_name: str,
    release_id: str,
) -> dict[str, object]:
    config = {
        "destination": f"{args.catalog}.{schema_name}",
        "service_name": f"pyspark-otel-release-gate-pure_autostart-{release_id}",
        "validation": "raise",
        "export_interval_millis": int(args.pure_autostart_export_interval_millis),
    }
    endpoint = str(args.pure_autostart_endpoint or "").strip()
    if endpoint:
        config["endpoint"] = endpoint
    return config


def _volume_path(catalog: str, schema: str, volume: str) -> str:
    return f"/Volumes/{catalog}/{schema}/{volume}"


def _upload_artifact(local_path: Path, *, volume_path: str, profile: str) -> str:
    destination = f"dbfs:{volume_path.rstrip('/')}/{local_path.name}"
    _run(["databricks", "fs", "cp", str(local_path), destination, "--overwrite", *_profile_args(profile)])
    return destination


def _upload_wheel(local_path: Path, *, volume_path: str, profile: str) -> str:
    return _upload_artifact(local_path, volume_path=volume_path, profile=profile)


def _build_cmd(*, backend_dependencies: tuple[str, ...]) -> list[str]:
    if importlib.util.find_spec("build") is not None:
        return [sys.executable, "-m", "build", "--no-isolation"]
    uv_path = shutil.which("uv")
    if uv_path:
        cmd = [uv_path, "run", "--no-project", "--with", "build"]
        for dependency in backend_dependencies:
            cmd.extend(["--with", dependency])
        cmd.extend(["python", "-m", "build", "--no-isolation"])
        return cmd
    raise RuntimeError("Building candidate wheels requires either 'python -m build' or 'uv build'")


def _build_candidate_wheels(
    *,
    startup_config: dict[str, object] | None = None,
) -> tuple[Path, Path, Path]:
    _run(_build_cmd(backend_dependencies=("hatchling",)), cwd=PYTHON_DIR, env=_build_env())
    _run(
        _build_cmd(backend_dependencies=("setuptools", "wheel")),
        cwd=STARTUP_PACKAGE_DIR,
        env=_build_env(startup_config=startup_config),
    )
    _run(
        _build_cmd(backend_dependencies=("setuptools", "wheel")),
        cwd=WORKLOAD_PACKAGE_DIR,
        env=_build_env(),
    )
    return (
        _latest_wheel("dist/pyspark_otel-*.whl"),
        _latest_wheel("packages/databricks_serverless_startup/dist/databricks_serverless_otel_startup-*.whl"),
        _latest_wheel("packages/release_gate_workloads/dist/pyspark_otel_release_gate_workloads-*.whl"),
    )


def _build_jvm_listener_jar() -> Path:
    _run(["make", "assembly-jvm"], cwd=REPO_ROOT, env=_build_env())
    return _latest_jvm_listener_jar()


def _needs_jvm_listener_jar(gates: tuple[str, ...]) -> bool:
    return "simplest" in gates


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default="", help="Optional Databricks CLI profile")
    parser.add_argument("--catalog", required=True, help="Catalog for telemetry tables")
    parser.add_argument(
        "--schema",
        default="",
        help="Exact schema for telemetry tables; overrides --schema-prefix when set",
    )
    parser.add_argument(
        "--schema-prefix",
        default="otel_release_gate",
        help="Prefix for the per-run telemetry schema",
    )
    parser.add_argument(
        "--artifact-catalog",
        default="",
        help="Catalog for the wheel artifact volume (defaults to --catalog)",
    )
    parser.add_argument(
        "--artifact-schema",
        default="otel_release_gate_artifacts",
        help="Schema for the wheel artifact volume",
    )
    parser.add_argument(
        "--artifact-volume",
        default="wheels",
        help="Volume name used to stage the candidate wheels",
    )
    parser.add_argument(
        "--release-id",
        default="",
        help="Release identifier used in schema names and telemetry markers",
    )
    parser.add_argument(
        "--verify-timeout-seconds",
        type=float,
        default=120.0,
        help="Serverless task-side wait timeout for persisted telemetry markers",
    )
    parser.add_argument(
        "--verify-poll-seconds",
        type=float,
        default=2.0,
        help="Serverless task-side poll interval for persisted telemetry markers",
    )
    parser.add_argument(
        "--fail-fast-max-seconds",
        type=float,
        default=20.0,
        help="Maximum allowed duration for the fail-fast validation task",
    )
    parser.add_argument(
        "--pure-autostart-endpoint",
        default=os.getenv("SPARK_OTEL_PURE_AUTOSTART_ENDPOINT", ""),
        help="Optional primary OTLP endpoint override baked into the pure-autostart startup wheel",
    )
    parser.add_argument(
        "--pure-autostart-export-interval-millis",
        type=int,
        default=int(os.getenv("SPARK_OTEL_PURE_AUTOSTART_EXPORT_INTERVAL_MILLIS", "250")),
        help="Metric export interval baked into the pure-autostart startup wheel",
    )
    parser.add_argument(
        "--cleanup-on-success",
        action="store_true",
        help="Drop the per-run telemetry schema after the gate succeeds",
    )
    parser.add_argument(
        "--external-endpoint",
        default="",
        help="Optional secondary OTLP endpoint for external Grafana fanout",
    )
    parser.add_argument(
        "--external-protocol",
        default="",
        help="Protocol for the optional secondary OTLP endpoint",
    )
    parser.add_argument(
        "--cloudwatch-service-credential",
        default=os.getenv("SPARK_OTEL_CLOUDWATCH_SERVICE_CREDENTIAL", ""),
        help="Unity Catalog service credential used by the CloudWatch Logs release gate",
    )
    parser.add_argument(
        "--cloudwatch-region",
        default=os.getenv("SPARK_OTEL_CLOUDWATCH_REGION", os.getenv("AWS_REGION", "us-west-2")),
        help="AWS region for the CloudWatch Logs release gate",
    )
    parser.add_argument(
        "--cloudwatch-log-group",
        default=os.getenv("SPARK_OTEL_CLOUDWATCH_LOG_GROUP", "/databricks/pyspark-otel/aws-sandbox"),
        help="CloudWatch log group for the CloudWatch Logs release gate",
    )
    parser.add_argument(
        "--cloudwatch-log-stream",
        default=os.getenv("SPARK_OTEL_CLOUDWATCH_LOG_STREAM", ""),
        help="CloudWatch log stream for the CloudWatch Logs release gate. Defaults to release-gate-<release-id>.",
    )
    parser.add_argument(
        "--gates",
        default="serverless",
        help="Comma-separated gates to run: serverless, serverless-forked, simplest, pure-autostart, sdp, or all",
    )
    parser.add_argument(
        "--bundle-target",
        default=os.getenv("SPARK_OTEL_RELEASE_BUNDLE_TARGET", "direct"),
        help="Databricks bundle target for release jobs. Defaults to a direct-engine target.",
    )
    parser.add_argument(
        "--skip-build",
        action="store_true",
        help="Reuse existing wheels from python/dist instead of rebuilding them",
    )
    parser.add_argument(
        "--pyspark-wheel",
        default="",
        help="Explicit path to the candidate pyspark-otel wheel",
    )
    parser.add_argument(
        "--startup-wheel",
        default="",
        help="Explicit path to the candidate databricks-serverless startup wheel",
    )
    parser.add_argument(
        "--workload-wheel",
        default="",
        help="Explicit path to the candidate release-gate workload wheel",
    )
    parser.add_argument(
        "--jvm-listener-jar",
        default="",
        help="Explicit path to the candidate JVM listener assembly JAR",
    )
    parser.add_argument(
        "--classic-spark-version",
        default=os.getenv("SPARK_OTEL_CLASSIC_SPARK_VERSION", "17.3.x-scala2.13"),
        help="Databricks Runtime for the Classic JVM task",
    )
    parser.add_argument(
        "--classic-node-type-id",
        default=os.getenv("SPARK_OTEL_CLASSIC_NODE_TYPE_ID", "m-fleet.xlarge"),
        help="Node type for the Classic JVM task",
    )
    parser.add_argument(
        "--classic-otlp-endpoint",
        default=os.getenv("SPARK_OTEL_CLASSIC_OTLP_ENDPOINT", ""),
        help="Workspace OTLP endpoint for the Classic JVM task",
    )
    parser.add_argument(
        "--classic-auth-secret-scope",
        default=os.getenv("SPARK_OTEL_CLASSIC_AUTH_SECRET_SCOPE", "pyspark-otel-release-gate"),
        help="Databricks secret scope used to stage Classic JVM OAuth credentials",
    )
    parser.add_argument(
        "--classic-auth-client-id-ref",
        default=os.getenv("SPARK_OTEL_CLASSIC_AUTH_CLIENT_ID_REF", ""),
        help="Secret reference or value for the Classic JVM OAuth client id",
    )
    parser.add_argument(
        "--classic-auth-client-secret-ref",
        default=os.getenv("SPARK_OTEL_CLASSIC_AUTH_CLIENT_SECRET_REF", ""),
        help="Secret reference for the Classic JVM OAuth client secret",
    )
    args = parser.parse_args()
    gates = _parse_gates(args.gates)
    cloudwatch_only = gates == ("cloudwatch",)
    needs_jvm_listener_jar = _needs_jvm_listener_jar(gates)

    release_seed = args.release_id or str(int(time.time()))
    release_id = _sanitize_identifier(release_seed, default="release_gate")
    if args.schema:
        schema_name = _sanitize_identifier(args.schema, default="otel_release_gate")
    else:
        schema_name = _sanitize_identifier(f"{args.schema_prefix}_{release_id}", default="otel_release_gate")

    pure_autostart_config = (
        _pure_autostart_startup_config(args, schema_name=schema_name, release_id=release_id)
        if "pure-autostart" in gates
        else None
    )

    if args.skip_build:
        if "pure-autostart" in gates and (not args.startup_wheel or not args.workload_wheel):
            raise RuntimeError(
                "The pure-autostart gate requires a startup wheel with baked destination config "
                "and a release-gate workload wheel; omit --skip-build or pass --startup-wheel "
                "and --workload-wheel explicitly."
            )
        pyspark_wheel = Path(args.pyspark_wheel) if args.pyspark_wheel else _latest_wheel("dist/pyspark_otel-*.whl")
        if cloudwatch_only:
            startup_wheel = None
            workload_wheel = None
        else:
            startup_wheel = (
                Path(args.startup_wheel)
                if args.startup_wheel
                else _latest_wheel(
                    "packages/databricks_serverless_startup/dist/databricks_serverless_otel_startup-*.whl"
                )
            )
            workload_wheel = (
                Path(args.workload_wheel)
                if args.workload_wheel
                else _latest_wheel("packages/release_gate_workloads/dist/pyspark_otel_release_gate_workloads-*.whl")
            )
        jvm_listener_jar = (
            Path(args.jvm_listener_jar)
            if args.jvm_listener_jar
            else (_latest_jvm_listener_jar() if needs_jvm_listener_jar else None)
        )
    elif cloudwatch_only:
        _run(_build_cmd(backend_dependencies=("hatchling",)), cwd=PYTHON_DIR, env=_build_env())
        pyspark_wheel = _latest_wheel("dist/pyspark_otel-*.whl")
        startup_wheel = None
        workload_wheel = None
        jvm_listener_jar = None
    else:
        pyspark_wheel, startup_wheel, workload_wheel = _build_candidate_wheels(startup_config=pure_autostart_config)
        jvm_listener_jar = _build_jvm_listener_jar() if needs_jvm_listener_jar else None

    artifact_catalog = args.artifact_catalog or args.catalog
    artifact_schema = _sanitize_identifier(args.artifact_schema, default="otel_release_gate_artifacts")
    artifact_volume = _sanitize_identifier(args.artifact_volume, default="wheels")
    artifact_volume_path = _volume_path(artifact_catalog, artifact_schema, artifact_volume)

    _allow_already_exists(
        [
            "databricks",
            "schemas",
            "create",
            artifact_schema,
            artifact_catalog,
            *_profile_args(args.profile),
        ]
    )
    _allow_already_exists(
        [
            "databricks",
            "volumes",
            "create",
            artifact_catalog,
            artifact_schema,
            artifact_volume,
            "MANAGED",
            *_profile_args(args.profile),
        ]
    )
    _run(["databricks", "fs", "mkdirs", f"dbfs:{artifact_volume_path}", *_profile_args(args.profile)], check=False)

    _upload_wheel(pyspark_wheel, volume_path=artifact_volume_path, profile=args.profile)
    if startup_wheel is not None:
        _upload_wheel(startup_wheel, volume_path=artifact_volume_path, profile=args.profile)
    if workload_wheel is not None:
        _upload_wheel(workload_wheel, volume_path=artifact_volume_path, profile=args.profile)
    if jvm_listener_jar is not None:
        _upload_artifact(jvm_listener_jar, volume_path=artifact_volume_path, profile=args.profile)
        _upload_artifact(CLASSIC_INIT_SCRIPT, volume_path=artifact_volume_path, profile=args.profile)

    if cloudwatch_only:
        cloudwatch_job_params = _cloudwatch_gate_job_params(args, schema_name=schema_name, release_id=release_id)
        workspace_dir = _cloudwatch_workspace_dir(
            profile=args.profile,
            bundle_target=args.bundle_target,
            release_id=release_id,
        )
        _stage_cloudwatch_notebooks(profile=args.profile, workspace_dir=workspace_dir)
        _submit_cloudwatch_gate(
            profile=args.profile,
            workspace_dir=workspace_dir,
            artifact_volume_path=artifact_volume_path,
            pyspark_wheel=pyspark_wheel,
            params=cloudwatch_job_params,
        )
        print(
            json.dumps(
                {
                    "artifact_volume_path": artifact_volume_path,
                    "pyspark_wheel": str(pyspark_wheel),
                    "startup_wheel": "",
                    "workload_wheel": "",
                    "jvm_listener_jar": "",
                    "catalog": args.catalog,
                    "schema": schema_name,
                    "release_id": release_id,
                    "gates": list(gates),
                    "jobs_run": ["cloudwatch_logs_check"],
                    "cloudwatch_workspace_dir": workspace_dir,
                    "pure_autostart_startup_config": {},
                },
                sort_keys=True,
            )
        )
        return 0

    classic_otlp_endpoint = args.classic_otlp_endpoint.strip()
    if needs_jvm_listener_jar and not classic_otlp_endpoint:
        classic_otlp_endpoint = _workspace_otlp_endpoint(args.profile)
    classic_auth_client_id_ref = args.classic_auth_client_id_ref.strip()
    classic_auth_client_secret_ref = args.classic_auth_client_secret_ref.strip()
    if needs_jvm_listener_jar and not (classic_auth_client_id_ref and classic_auth_client_secret_ref):
        classic_auth_client_id_ref, classic_auth_client_secret_ref = _sync_classic_auth_secrets(
            profile=args.profile,
            scope=args.classic_auth_secret_scope,
        )

    bundle_vars = {
        "artifact_volume_path": artifact_volume_path,
        "pyspark_wheel_name": pyspark_wheel.name,
        "startup_wheel_name": startup_wheel.name,
        "workload_wheel_name": workload_wheel.name,
        "jvm_listener_jar_name": jvm_listener_jar.name if jvm_listener_jar is not None else JVM_LISTENER_JAR.name,
        "classic_init_script_name": CLASSIC_INIT_SCRIPT.name,
        "classic_spark_version": args.classic_spark_version,
        "classic_node_type_id": args.classic_node_type_id,
        "classic_destination": f"{args.catalog}.{schema_name}",
        "classic_service_name": f"pyspark-otel-simplest-classic-{release_id}",
        "classic_otlp_endpoint": classic_otlp_endpoint or "http://localhost:4318",
        "classic_auth_client_id_ref": classic_auth_client_id_ref,
        "classic_auth_client_secret_ref": classic_auth_client_secret_ref,
    }

    _run(
        [
            "databricks",
            "bundle",
            "validate",
            *_profile_args(args.profile),
            *_bundle_target_args(args.bundle_target),
            *_bundle_var_args(bundle_vars),
        ],
        cwd=BUNDLE_DIR,
        env=_bundle_env(),
    )
    _run(
        [
            "databricks",
            "bundle",
            "deploy",
            *_profile_args(args.profile),
            *_bundle_target_args(args.bundle_target),
            *_bundle_var_args(bundle_vars),
        ],
        cwd=BUNDLE_DIR,
        env=_bundle_env(),
    )

    job_params = _release_gate_job_params(args, schema_name=schema_name, release_id=release_id)
    simplest_job_params = _simplest_gate_job_params(args, schema_name=schema_name, release_id=release_id)
    cloudwatch_job_params = (
        _cloudwatch_gate_job_params(args, schema_name=schema_name, release_id=release_id)
        if "cloudwatch" in gates
        else {}
    )
    gate_jobs = {
        "serverless": ("serverless_release_gate", job_params),
        "serverless-forked": ("serverless_forked_export_check", job_params),
        "simplest": ("simplest_configs_e2e", simplest_job_params),
        "pure-autostart": ("serverless_pure_autostart_gate", simplest_job_params),
        "sdp": ("sdp_python_release_gate", job_params),
        "cloudwatch": ("cloudwatch_logs_check", cloudwatch_job_params),
    }
    jobs_run = []
    for gate in gates:
        job_name, params = gate_jobs[gate]
        params_arg = ",".join(f"{key}={value}" for key, value in params.items())
        jobs_run.append(job_name)
        _run(
            [
                "databricks",
                "bundle",
                "run",
                *_profile_args(args.profile),
                *_bundle_target_args(args.bundle_target),
                *_bundle_var_args(bundle_vars),
                "--params",
                params_arg,
                job_name,
            ],
            cwd=BUNDLE_DIR,
            env=_bundle_env(),
        )

    print(
        json.dumps(
            {
                "artifact_volume_path": artifact_volume_path,
                "pyspark_wheel": str(pyspark_wheel),
                "startup_wheel": str(startup_wheel),
                "workload_wheel": str(workload_wheel),
                "jvm_listener_jar": str(jvm_listener_jar) if jvm_listener_jar is not None else "",
                "catalog": args.catalog,
                "schema": schema_name,
                "release_id": release_id,
                "gates": list(gates),
                "jobs_run": list(jobs_run),
                "pure_autostart_startup_config": pure_autostart_config or {},
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
