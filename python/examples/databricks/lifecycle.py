#!/usr/bin/env python3
"""Deploy, run, and destroy the Databricks Python telemetry demo bundle."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import shlex
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.parse import quote as url_quote

BUNDLE_NAME = "pyspark-otel-databricks-python-demo"
DEFAULT_VIEWER_SPARK_VERSION = "17.3.x-scala2.13"
DEFAULT_VIEWER_NODE_TYPE_ID = "r5d.large"
HERE = Path(__file__).resolve().parent
PYTHON_ROOT = HERE.parent.parent
STATE_PATH = HERE / ".demo-state.json"


def _run(
    cmd: list[str],
    *,
    cwd: Path = HERE,
    capture: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    print("+ " + shlex.join(cmd))
    env = os.environ.copy()
    if len(cmd) >= 2 and cmd[0] == "databricks" and cmd[1] == "bundle":
        env.setdefault("DATABRICKS_BUNDLE_ENGINE", "direct")
    try:
        return subprocess.run(
            cmd,
            cwd=cwd,
            check=check,
            text=True,
            capture_output=capture,
            env=env,
        )
    except subprocess.CalledProcessError as exc:
        if capture:
            if exc.stdout:
                print(exc.stdout, end="")
            if exc.stderr:
                print(exc.stderr, end="", file=sys.stderr)
        raise


def _current_user(profile: str) -> str:
    result = _run(["databricks", "current-user", "me", "--profile", profile, "-o", "json"], capture=True)
    payload = json.loads(result.stdout)
    user_name = payload.get("userName") or payload.get("user_name")
    if not user_name:
        raise RuntimeError(f"Could not determine workspace user from: {payload}")
    return str(user_name)


def _workspace_host(profile: str) -> str:
    result = _run(["databricks", "auth", "env", "--profile", profile], capture=True)
    payload = json.loads(result.stdout)
    return str((payload.get("env") or {}).get("DATABRICKS_HOST") or "").rstrip("/")


def _safe_name(value: str) -> str:
    sanitized = re.sub(r"[^A-Za-z0-9_-]+", "-", value).strip("-").lower()
    return sanitized[:48] or "user"


def _default_app_name(user_name: str) -> str:
    user_part = _safe_name(user_name.split("@", 1)[0])
    return f"otel-demo-{user_part}"[:30].rstrip("-")


def _workspace_root(user_name: str, target: str) -> str:
    return f"/Workspace/Users/{user_name}/.bundle/{BUNDLE_NAME}/{target}"


def _viewer_cluster_name(user_name: str, target: str) -> str:
    user_part = _safe_name(user_name.split("@", 1)[0])
    target_part = _safe_name(target).replace("_", "-")
    return f"pyspark-otel-viewer-{target_part}-{user_part}"[:85].rstrip("-")


def _build_wheel() -> Path:
    _run(["uv", "build", "--wheel", "--out-dir", "dist"], cwd=PYTHON_ROOT)
    wheels = sorted((PYTHON_ROOT / "dist").glob("pyspark_otel-*.whl"), key=lambda path: path.stat().st_mtime)
    if not wheels:
        raise RuntimeError("uv build completed but no pyspark_otel wheel was found in python/dist")
    return wheels[-1]


def _upload_wheel(profile: str, wheel: Path, wheel_path: str) -> None:
    workspace_dir = str(Path(wheel_path).parent)
    _run(["databricks", "workspace", "mkdirs", workspace_dir, "--profile", profile])
    _run(
        [
            "databricks",
            "workspace",
            "import",
            wheel_path,
            "--file",
            str(wheel),
            "--format",
            "RAW",
            "--overwrite",
            "--profile",
            profile,
        ]
    )


def _upload_workspace_file(profile: str, source: Path, destination: str) -> None:
    _run(["databricks", "workspace", "mkdirs", str(Path(destination).parent), "--profile", profile])
    _run(
        [
            "databricks",
            "workspace",
            "import",
            destination,
            "--file",
            str(source),
            "--format",
            "RAW",
            "--overwrite",
            "--profile",
            profile,
        ]
    )


def _upload_workspace_notebook(profile: str, source: Path, destination: str) -> None:
    _run(["databricks", "workspace", "mkdirs", str(Path(destination).parent), "--profile", profile])
    _run(
        [
            "databricks",
            "workspace",
            "import",
            destination,
            "--file",
            str(source),
            "--format",
            "SOURCE",
            "--language",
            "PYTHON",
            "--overwrite",
            "--profile",
            profile,
        ]
    )


def _write_viewer_notebook(state: dict[str, Any]) -> Path:
    content = (HERE / "notebooks" / "live_viewer.py").read_text(encoding="utf-8")
    replacements = {
        'dbutils.widgets.text("catalog", "main")': (
            f'dbutils.widgets.text("catalog", {json.dumps(state["catalog"])})'
        ),
        'dbutils.widgets.text("schema", "otel")': f'dbutils.widgets.text("schema", {json.dumps(state["schema"])})',
        'dbutils.widgets.text("service_prefix", "oteldemo")': (
            f'dbutils.widgets.text("service_prefix", {json.dumps(state["service_prefix"])})'
        ),
    }
    for old, new in replacements.items():
        content = content.replace(old, new)

    notebook = Path("/tmp") / f"{BUNDLE_NAME}-{state['target']}-live-viewer.py"
    notebook.write_text(content, encoding="utf-8")
    return notebook


def _deploy_viewer_notebook(state: dict[str, Any]) -> None:
    _upload_workspace_notebook(state["profile"], _write_viewer_notebook(state), state["viewer_path"])


def _app_exists(profile: str, app_name: str) -> bool:
    return _get_app(profile, app_name) is not None


def _get_app(profile: str, app_name: str) -> dict[str, Any] | None:
    result = _run(
        ["databricks", "apps", "get", app_name, "--profile", profile, "-o", "json"],
        capture=True,
        check=False,
    )
    if result.returncode != 0:
        return None
    return json.loads(result.stdout)


def _app_compute_state(app: dict[str, Any] | None) -> str:
    return str(((app or {}).get("compute_status") or {}).get("state") or "").upper()


def _wait_for_app_compute_state(profile: str, app_name: str, *, timeout_seconds: int = 600) -> str:
    deadline = time.time() + timeout_seconds
    while True:
        state = _app_compute_state(_get_app(profile, app_name))
        if state not in {"STARTING", "STOPPING"}:
            return state
        if time.time() >= deadline:
            raise TimeoutError(f"Timed out waiting for app {app_name} compute to settle; last state: {state}")
        time.sleep(10)


def _ensure_app_resource(state: dict[str, Any]) -> None:
    profile = state["profile"]
    app_name = state["app_name"]
    if _app_exists(profile, app_name):
        state["app_available"] = True
        return

    _run(
        [
            "databricks",
            "apps",
            "create",
            app_name,
            "--description",
            "Minimal Databricks Apps producer for the pyspark-otel Python demo.",
            "--no-compute",
            "--no-wait",
            "--profile",
            profile,
            "-o",
            "json",
        ],
    )
    state["app_available"] = True


def _write_app_yml(state: dict[str, Any], wheel_name: str) -> Path:
    def quote(value: str) -> str:
        return json.dumps(value)

    host = str(state.get("workspace_host") or "").rstrip("/")
    endpoint = f"{host}/api/2.0/otel" if host else ""
    content = "\n".join([
        "command:",
        "  - python",
        "  - app.py",
        "",
        "env:",
        "  - name: OTEL_CATALOG",
        f"    value: {quote(state['catalog'])}",
        "  - name: OTEL_SCHEMA",
        f"    value: {quote(state['schema'])}",
        "  - name: OTEL_SERVICE_NAME",
        f"    value: {quote(state['service_prefix'] + 'apps')}",
        "  - name: DATABRICKS_HOST",
        f"    value: {quote(host)}",
        "  - name: PYSPARK_OTEL_EXPORTER_OTLP_ENDPOINT",
        f"    value: {quote(endpoint)}",
        "  - name: PYSPARK_OTEL_EXPORTER_OTLP_PROTOCOL",
        '    value: "http/protobuf"',
        "  - name: PYSPARK_OTEL_WHEEL_PATH",
        f"    value: {quote('wheels/' + wheel_name)}",
        "",
    ])
    app_yml = Path("/tmp") / f"{BUNDLE_NAME}-{state['target']}-app.yml"
    app_yml.write_text(content, encoding="utf-8")
    return app_yml


def _deploy_app_source(state: dict[str, Any]) -> None:
    _ensure_app_resource(state)

    app_source = f"{state['workspace_root']}/files/app"
    wheel_file = Path(state["wheel_file"])
    wheel_name = wheel_file.name
    _upload_workspace_file(state["profile"], wheel_file, f"{app_source}/wheels/{wheel_name}")
    _upload_workspace_file(state["profile"], _write_app_yml(state, wheel_name), f"{app_source}/app.yml")
    compute_state = _wait_for_app_compute_state(state["profile"], state["app_name"])
    if compute_state != "ACTIVE":
        _run(
            [
                "databricks",
                "apps",
                "start",
                state["app_name"],
                "--timeout",
                "10m",
                "--profile",
                state["profile"],
            ],
        )
    _run(
        [
            "databricks",
            "apps",
            "deploy",
            state["app_name"],
            "--source-code-path",
            app_source,
            "--mode",
            "SNAPSHOT",
            "--skip-validation",
            "--profile",
            state["profile"],
        ]
    )


def _delete_app_resource(state: dict[str, Any]) -> None:
    app_name = str(state.get("app_name") or "").strip()
    profile = str(state.get("profile") or "").strip()
    if not app_name or not profile or not _app_exists(profile, app_name):
        return
    _run(["databricks", "apps", "delete", app_name, "--auto-approve", "--profile", profile], check=False)


def _bundle_vars(state: dict[str, Any]) -> list[str]:
    return [
        "--var",
        f"catalog={state['catalog']}",
        "--var",
        f"schema={state['schema']}",
        "--var",
        f"app_name={state['app_name']}",
        "--var",
        f"model_name={state['model_name']}",
        "--var",
        f"serving_endpoint_name={state['serving_endpoint_name']}",
        "--var",
        f"service_prefix={state['service_prefix']}",
        "--var",
        f"wheel_path={state['wheel_path']}",
    ]


def _bundle_cmd(state: dict[str, Any], *args: str) -> list[str]:
    return ["databricks", "bundle", *args, "-t", state["target"], "--profile", state["profile"], *_bundle_vars(state)]


def _json_stdout(result: subprocess.CompletedProcess[str]) -> dict[str, Any]:
    output = result.stdout.strip()
    if not output:
        return {}
    return json.loads(output)


def _bundle_summary(state: dict[str, Any]) -> dict[str, Any]:
    return _json_stdout(_run(_bundle_cmd(state, "summary", "-o", "json"), capture=True))


def _workspace_id_from_url(url: str) -> str:
    parsed = urlparse(url)
    return (parse_qs(parsed.query).get("o") or [""])[0]


def _workspace_id_from_summary(summary: dict[str, Any]) -> str:
    resources = summary.get("resources") or {}
    for group in resources.values():
        if not isinstance(group, dict):
            continue
        for resource in group.values():
            if not isinstance(resource, dict):
                continue
            workspace_id = _workspace_id_from_url(str(resource.get("url") or ""))
            if workspace_id:
                return workspace_id
    return ""


def _workspace_object_status(profile: str, path: str) -> dict[str, Any]:
    result = _run(["databricks", "workspace", "get-status", path, "--profile", profile, "-o", "json"], capture=True)
    return _json_stdout(result)


def _notebook_url(state: dict[str, Any], *, cluster_id: str = "", workspace_id: str = "") -> str:
    host = str(state.get("workspace_host") or "").rstrip("/")
    if not host:
        return ""

    status = _workspace_object_status(state["profile"], state["viewer_path"])
    object_id = str(status.get("object_id") or status.get("resource_id") or "").strip()
    if not object_id:
        return ""

    params = {}
    if workspace_id:
        params["o"] = workspace_id
    if cluster_id:
        params["clusterId"] = cluster_id
    query = f"?{urlencode(params)}" if params else ""
    return f"{host}/{query}#notebook/{url_quote(object_id)}"


def _cluster_url(state: dict[str, Any], *, cluster_id: str, workspace_id: str = "") -> str:
    host = str(state.get("workspace_host") or "").rstrip("/")
    if not host or not cluster_id:
        return ""
    query = f"?{urlencode({'o': workspace_id})}" if workspace_id else ""
    return f"{host}/compute/clusters/{url_quote(cluster_id)}{query}"


def _job_id(summary: dict[str, Any], key: str) -> str:
    job = ((summary.get("resources") or {}).get("jobs") or {}).get(key) or {}
    job_id = str(job.get("id") or "").strip()
    if not job_id:
        raise RuntimeError(f"Bundle summary did not include a job ID for {key!r}")
    return job_id


def _run_job_now(profile: str, job_id: str, parameters: dict[str, str]) -> dict[str, Any]:
    payload = {"job_id": int(job_id), "job_parameters": parameters}
    result = _run(
        [
            "databricks",
            "jobs",
            "run-now",
            "--no-wait",
            "--profile",
            profile,
            "-o",
            "json",
            "--json",
            json.dumps(payload),
        ],
        capture=True,
    )
    return _json_stdout(result)


def _run_link(run: dict[str, Any]) -> str:
    return str(run.get("run_page_url") or run.get("run_url") or run.get("run_id") or "")


def _cluster_get(profile: str, cluster_id: str) -> dict[str, Any]:
    if not cluster_id:
        return {}
    result = _run(
        ["databricks", "clusters", "get", cluster_id, "--profile", profile, "-o", "json"],
        capture=True,
        check=False,
    )
    if result.returncode != 0:
        return {}
    return _json_stdout(result)


def _create_viewer_cluster(state: dict[str, Any]) -> str:
    payload = {
        "cluster_name": state["viewer_cluster_name"],
        "spark_version": state["viewer_spark_version"],
        "node_type_id": state["viewer_node_type_id"],
        "num_workers": 0,
        "autotermination_minutes": 60,
        "data_security_mode": "SINGLE_USER",
        "single_user_name": state["workspace_user"],
        "runtime_engine": "STANDARD",
        "spark_conf": {
            "spark.databricks.cluster.profile": "singleNode",
            "spark.master": "local[*, 4]",
        },
        "custom_tags": {
            "ResourceClass": "SingleNode",
            "pyspark-otel-demo": state["target"],
        },
    }
    result = _run(
        [
            "databricks",
            "api",
            "post",
            "/api/2.1/clusters/create",
            "--profile",
            state["profile"],
            "--json",
            json.dumps(payload),
        ],
        capture=True,
        check=False,
    )
    if result.returncode != 0:
        if result.stdout:
            print(result.stdout, end="")
        if result.stderr:
            print(result.stderr, end="", file=sys.stderr)
        return ""
    return str(_json_stdout(result).get("cluster_id") or "")


def _ensure_viewer_cluster(state: dict[str, Any]) -> dict[str, str]:
    profile = state["profile"]
    cluster_id = str(state.get("viewer_cluster_id") or "").strip()
    cluster = _cluster_get(profile, cluster_id)
    if not cluster:
        cluster_id = _create_viewer_cluster(state)
        if not cluster_id:
            return {"cluster_id": "", "cluster_state": "unavailable"}
        cluster = _cluster_get(profile, cluster_id)

    state["viewer_cluster_id"] = cluster_id
    cluster_state = str(cluster.get("state") or "").upper()
    if cluster_state in {"TERMINATED", "ERROR", "UNKNOWN"}:
        _run(["databricks", "clusters", "start", cluster_id, "--no-wait", "--profile", profile], check=False)
        cluster_state = "PENDING"

    return {"cluster_id": cluster_id, "cluster_state": cluster_state or "PENDING"}


def _delete_viewer_cluster(state: dict[str, Any]) -> None:
    cluster_id = str(state.get("viewer_cluster_id") or "").strip()
    if not cluster_id:
        return
    _run(["databricks", "clusters", "permanent-delete", cluster_id, "--profile", state["profile"]], check=False)


def _write_state(state: dict[str, Any]) -> None:
    STATE_PATH.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _read_state(args: argparse.Namespace) -> dict[str, Any]:
    if STATE_PATH.exists():
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    else:
        user_name = _current_user(args.profile)
        app_name = args.app_name or _default_app_name(user_name)
        state = _new_state(args, user_name, app_name, wheel_path=args.wheel_path)
    if not state.get("workspace_host") and state.get("profile"):
        state["workspace_host"] = _workspace_host(state["profile"])

    provided_options = getattr(args, "provided_options", set())
    option_by_key = {
        "profile": "--profile",
        "target": "--target",
        "catalog": "--catalog",
        "schema": "--schema",
        "service_prefix": "--service-prefix",
        "app_name": "--app-name",
        "model_name": "--model-name",
        "serving_endpoint_name": "--serving-endpoint-name",
        "wheel_path": "--wheel-path",
        "viewer_spark_version": "--viewer-spark-version",
        "viewer_node_type_id": "--viewer-node-type-id",
    }
    state_option_keys = (
        "profile",
        "target",
        "catalog",
        "schema",
        "service_prefix",
        "viewer_spark_version",
        "viewer_node_type_id",
    )
    for key in state_option_keys:
        value = getattr(args, key, None)
        if value and option_by_key[key] in provided_options:
            state[key] = value
    if args.app_name and option_by_key["app_name"] in provided_options:
        state["app_name"] = args.app_name
    if args.model_name and option_by_key["model_name"] in provided_options:
        state["model_name"] = args.model_name
    if args.serving_endpoint_name and option_by_key["serving_endpoint_name"] in provided_options:
        state["serving_endpoint_name"] = args.serving_endpoint_name
    if args.wheel_path and option_by_key["wheel_path"] in provided_options:
        state["wheel_path"] = args.wheel_path
    state.setdefault("viewer_spark_version", DEFAULT_VIEWER_SPARK_VERSION)
    state.setdefault("viewer_node_type_id", DEFAULT_VIEWER_NODE_TYPE_ID)
    state.setdefault("viewer_cluster_name", _viewer_cluster_name(state["workspace_user"], state["target"]))
    return state


def _new_state(args: argparse.Namespace, user_name: str, app_name: str, *, wheel_path: str = "") -> dict[str, Any]:
    model_name = args.model_name or "otel_python_demo_model"
    endpoint_name = args.serving_endpoint_name or f"{app_name}-model-serving"
    workspace_root = _workspace_root(user_name, args.target)
    return {
        "profile": args.profile,
        "target": args.target,
        "catalog": args.catalog,
        "schema": args.schema,
        "service_prefix": args.service_prefix,
        "app_name": app_name,
        "model_name": model_name,
        "serving_endpoint_name": endpoint_name,
        "workspace_user": user_name,
        "workspace_root": workspace_root,
        "viewer_path": f"{workspace_root}/files/notebooks/live_viewer",
        "viewer_cluster_name": _viewer_cluster_name(user_name, args.target),
        "viewer_spark_version": args.viewer_spark_version,
        "viewer_node_type_id": args.viewer_node_type_id,
        "wheel_path": wheel_path,
    }


def deploy(args: argparse.Namespace) -> None:
    user_name = _current_user(args.profile)
    app_name = args.app_name or _default_app_name(user_name)
    state = _new_state(args, user_name, app_name)
    state["workspace_host"] = _workspace_host(args.profile)
    build_id = args.build_id or dt.datetime.utcnow().strftime("%Y%m%d%H%M%S")
    wheel = _build_wheel()
    state["wheel_file"] = str(wheel)
    state["build_id"] = build_id
    state["wheel_path"] = f"{state['workspace_root']}/wheels/{build_id}/{wheel.name}"

    _upload_wheel(args.profile, wheel, state["wheel_path"])
    _run(_bundle_cmd(state, "validate"))
    _run(_bundle_cmd(state, "deploy", "--auto-approve"))
    _deploy_viewer_notebook(state)
    _deploy_app_source(state)
    summary = _bundle_summary(state)
    workspace_id = _workspace_id_from_summary(summary)
    if workspace_id:
        state["workspace_id"] = workspace_id
    _write_state(state)
    _run(_bundle_cmd(state, "summary"), check=False)

    print("\nDeployment state written to " + str(STATE_PATH))
    print("Live viewer: " + state["viewer_path"])
    viewer_url = _notebook_url(state, workspace_id=workspace_id)
    if viewer_url:
        print("Live viewer URL: " + viewer_url)


def run_demo(args: argparse.Namespace) -> None:
    state = _read_state(args)
    summary = _bundle_summary(state)
    workspace_id = str(state.get("workspace_id") or _workspace_id_from_summary(summary))
    if workspace_id:
        state["workspace_id"] = workspace_id
    launch_job_id = _job_id(summary, "launch_demo")

    launch_params = {
        "catalog": state["catalog"],
        "schema": state["schema"],
        "service_prefix": state["service_prefix"],
        "viewer_path": state["viewer_path"],
        "app_name": state["app_name"],
        "model_name": state["model_name"],
        "serving_endpoint_name": state["serving_endpoint_name"],
        "wheel_path": state["wheel_path"],
    }
    launch_run = _run_job_now(state["profile"], launch_job_id, launch_params)
    launch_run_id = str(launch_run.get("run_id") or "").strip()
    if not launch_run_id:
        raise RuntimeError(f"Launch job did not return a run_id: {launch_run}")

    viewer_cluster = _ensure_viewer_cluster(state)
    _write_state(state)

    cluster_id = viewer_cluster["cluster_id"]
    viewer_url = _notebook_url(state, cluster_id=cluster_id, workspace_id=workspace_id)
    print("Live viewer notebook: " + (viewer_url or state["viewer_path"]))
    if cluster_id:
        print("Viewer cluster: " + cluster_id + " (" + viewer_cluster["cluster_state"] + ")")
        cluster_url = _cluster_url(state, cluster_id=cluster_id, workspace_id=workspace_id)
        if cluster_url:
            print("Viewer cluster URL: " + cluster_url)
    print("Launch run: " + _run_link(launch_run))


def destroy(args: argparse.Namespace) -> None:
    state = _read_state(args)
    if not args.skip_cleanup:
        cleanup = _run(_bundle_cmd(state, "run", "cleanup_demo"), check=False)
        if cleanup.returncode != 0 and args.strict_cleanup:
            raise subprocess.CalledProcessError(cleanup.returncode, cleanup.args)

    _delete_app_resource(state)
    _delete_viewer_cluster(state)
    destroy_cmd = _bundle_cmd(state, "destroy", "--auto-approve")
    _run(destroy_cmd)
    _run(
        [
            "databricks",
            "workspace",
            "delete",
            state["workspace_root"],
            "--recursive",
            "--profile",
            state["profile"],
        ],
        check=False,
    )
    if STATE_PATH.exists():
        STATE_PATH.unlink()


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("deploy", "run", "destroy"))
    parser.add_argument("--profile", default=os.getenv("DATABRICKS_PROFILE", "DEFAULT"))
    parser.add_argument("--target", default=os.getenv("DATABRICKS_BUNDLE_TARGET", "dev"))
    parser.add_argument("--catalog", default=os.getenv("OTEL_CATALOG", "main"))
    parser.add_argument("--schema", default=os.getenv("OTEL_SCHEMA", "otel"))
    parser.add_argument("--service-prefix", default=os.getenv("OTEL_SERVICE_PREFIX", "oteldemo"))
    parser.add_argument("--app-name", default=os.getenv("OTEL_APP_NAME"))
    parser.add_argument("--model-name", default=os.getenv("OTEL_MODEL_NAME"))
    parser.add_argument("--serving-endpoint-name", default=os.getenv("OTEL_SERVING_ENDPOINT_NAME"))
    parser.add_argument("--wheel-path", default=os.getenv("OTEL_WHEEL_PATH", ""))
    parser.add_argument(
        "--viewer-spark-version",
        default=os.getenv("OTEL_VIEWER_SPARK_VERSION", DEFAULT_VIEWER_SPARK_VERSION),
    )
    parser.add_argument(
        "--viewer-node-type-id",
        default=os.getenv("OTEL_VIEWER_NODE_TYPE_ID", DEFAULT_VIEWER_NODE_TYPE_ID),
    )
    parser.add_argument("--build-id", default=os.getenv("OTEL_BUILD_ID", ""))
    parser.add_argument("--skip-cleanup", action="store_true")
    parser.add_argument("--strict-cleanup", action="store_true")
    args = parser.parse_args(argv)
    args.provided_options = {token.split("=", 1)[0] for token in argv if token.startswith("--")}
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv or sys.argv[1:])
    if args.command == "deploy":
        deploy(args)
    elif args.command == "run":
        run_demo(args)
    elif args.command == "destroy":
        destroy(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
