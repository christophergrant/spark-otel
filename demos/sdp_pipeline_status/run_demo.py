"""Run the canonical SDP pipeline status demo against a Databricks workspace.

This creates:
1. An upstream SDP pipeline that reads JSON from a UC volume and emits
   `observe()` medians for three timestamp columns.
2. A downstream SDP pipeline that depends on the upstream output table.

The script renders notebook-source templates, uploads them to the workspace,
creates both pipelines, and runs them in sequence.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import tempfile
import time
from pathlib import Path
from string import Template

THIS_DIR = Path(__file__).resolve().parent
TEMPLATE_DIR = THIS_DIR / "templates"


def _run(command: list[str]) -> str:
    proc = subprocess.run(command, capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(
            "Command failed:\n"
            + " ".join(command)
            + "\nSTDOUT:\n"
            + proc.stdout
            + "\nSTDERR:\n"
            + proc.stderr
        )
    return proc.stdout


def _render(template_name: str, values: dict[str, str], out_path: Path) -> None:
    template = Template((TEMPLATE_DIR / template_name).read_text())
    out_path.write_text(template.substitute(values), encoding="utf-8")


def _table_fqn(catalog: str, schema: str, table_name: str) -> str:
    return f"{catalog}.{schema}.{table_name}"


def _poll_update(profile: str, pipeline_id: str, update_id: str, *, timeout_seconds: int = 1800) -> dict:
    deadline = time.time() + timeout_seconds
    last_state = None
    while time.time() < deadline:
        payload = json.loads(
            _run(
                [
                    "databricks",
                    "pipelines",
                    "get-update",
                    pipeline_id,
                    update_id,
                    "--profile",
                    profile,
                    "-o",
                    "json",
                ]
            )
        )
        update = payload["update"]
        state = update["state"]
        if state != last_state:
            print(f"[{pipeline_id}] state={state}")
            last_state = state
        if state == "COMPLETED":
            return payload
        if state in {"FAILED", "CANCELED"}:
            raise RuntimeError(json.dumps(payload, indent=2))
        time.sleep(15)
    raise TimeoutError(f"Timed out waiting for pipeline {pipeline_id} update {update_id}")


def _create_pipeline_spec(name: str, catalog: str, schema: str, notebook_path: str) -> dict:
    return {
        "name": name,
        "development": True,
        "continuous": False,
        "channel": "CURRENT",
        "catalog": catalog,
        "target": schema,
        "serverless": True,
        "libraries": [{"notebook": {"path": notebook_path}}],
    }


def _write_input_jsonl(path: Path) -> None:
    rows = [
        {
            "id": 1,
            "event_ts": "2026-03-08T10:00:00Z",
            "ingest_ts": "2026-03-08T10:10:00Z",
            "processed_ts": "2026-03-08T10:20:00Z",
            "payload": "alpha",
        },
        {
            "id": 2,
            "event_ts": "2026-03-08T10:01:00Z",
            "ingest_ts": "2026-03-08T10:11:00Z",
            "processed_ts": "2026-03-08T10:21:00Z",
            "payload": "beta",
        },
        {
            "id": 3,
            "event_ts": "2026-03-08T10:02:00Z",
            "ingest_ts": "2026-03-08T10:12:00Z",
            "processed_ts": "2026-03-08T10:22:00Z",
            "payload": "gamma",
        },
        {
            "id": 4,
            "event_ts": "2026-03-08T10:03:00Z",
            "ingest_ts": "2026-03-08T10:13:00Z",
            "processed_ts": "2026-03-08T10:23:00Z",
            "payload": "delta",
        },
        {
            "id": 5,
            "event_ts": "2026-03-08T10:04:00Z",
            "ingest_ts": "2026-03-08T10:14:00Z",
            "processed_ts": "2026-03-08T10:24:00Z",
            "payload": "epsilon",
        },
    ]
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", default="DEFAULT")
    parser.add_argument("--workspace-host", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--otel-catalog", required=True)
    parser.add_argument("--otel-schema", required=True)
    parser.add_argument("--traces-table-name", default="otel_spans")
    parser.add_argument("--logs-table-name", default="otel_logs")
    parser.add_argument("--metrics-table-name", default="otel_metrics")
    parser.add_argument("--workspace-folder", required=True)
    parser.add_argument("--wheel-volume-path", required=True)
    parser.add_argument("--input-volume-root", required=True)
    parser.add_argument("--run-id", default=time.strftime("%Y%m%d%H%M%S", time.gmtime()))
    args = parser.parse_args()

    otlp_endpoint = args.workspace_host.rstrip("/") + "/api/2.0/otel"
    traces_table = _table_fqn(args.otel_catalog, args.otel_schema, args.traces_table_name)
    logs_table = _table_fqn(args.otel_catalog, args.otel_schema, args.logs_table_name)
    metrics_table = _table_fqn(args.otel_catalog, args.otel_schema, args.metrics_table_name)

    upstream_table = f"sdp_status_upstream_{args.run_id}"
    downstream_table = f"sdp_status_downstream_{args.run_id}"
    upstream_service = f"otel-sdp-status-demo-{args.run_id}-upstream"
    downstream_service = f"otel-sdp-status-demo-{args.run_id}-downstream"

    upstream_fqn = _table_fqn(args.catalog, args.schema, upstream_table)
    downstream_fqn = _table_fqn(args.catalog, args.schema, downstream_table)
    input_path = f"{args.input_volume_root.rstrip('/')}/sdp_status_demo_input_{args.run_id}"

    upstream_nb_path = f"{args.workspace_folder.rstrip('/')}/sdp_status_upstream_{args.run_id}"
    downstream_nb_path = f"{args.workspace_folder.rstrip('/')}/sdp_status_downstream_{args.run_id}"

    with tempfile.TemporaryDirectory(prefix="sdp_status_demo_") as tmp_dir:
        tmp_dir_path = Path(tmp_dir)
        input_file = tmp_dir_path / "input.json"
        upstream_nb = tmp_dir_path / "upstream.py"
        downstream_nb = tmp_dir_path / "downstream.py"
        upstream_spec = tmp_dir_path / "upstream_pipeline.json"
        downstream_spec = tmp_dir_path / "downstream_pipeline.json"

        _write_input_jsonl(input_file)

        shared_values = {
            "wheel_volume_path": args.wheel_volume_path,
            "otlp_endpoint": otlp_endpoint,
            "traces_table": traces_table,
            "logs_table": logs_table,
            "metrics_table": metrics_table,
        }
        _render(
            "upstream_pipeline.py.tmpl",
            shared_values
            | {
                "input_path": input_path,
                "upstream_table_name": upstream_table,
                "upstream_service_name": upstream_service,
                "upstream_function_name": upstream_table,
            },
            upstream_nb,
        )
        _render(
            "downstream_pipeline.py.tmpl",
            shared_values
            | {
                "upstream_table_fqn": upstream_fqn,
                "downstream_table_name": downstream_table,
                "downstream_service_name": downstream_service,
                "downstream_function_name": downstream_table,
            },
            downstream_nb,
        )

        upstream_spec.write_text(
            json.dumps(
                _create_pipeline_spec(
                    f"otel-sdp-status-demo-{args.run_id}-upstream",
                    args.catalog,
                    args.schema,
                    upstream_nb_path,
                )
            ),
            encoding="utf-8",
        )
        downstream_spec.write_text(
            json.dumps(
                _create_pipeline_spec(
                    f"otel-sdp-status-demo-{args.run_id}-downstream",
                    args.catalog,
                    args.schema,
                    downstream_nb_path,
                )
            ),
            encoding="utf-8",
        )

        _run(["databricks", "workspace", "mkdirs", args.workspace_folder, "--profile", args.profile])
        _run(["databricks", "fs", "mkdirs", f"dbfs:{input_path}", "--profile", args.profile])
        _run(
            [
                "databricks",
                "workspace",
                "import",
                upstream_nb_path,
                "--file",
                str(upstream_nb),
                "--language",
                "PYTHON",
                "--format",
                "SOURCE",
                "--overwrite",
                "--profile",
                args.profile,
            ]
        )
        _run(
            [
                "databricks",
                "workspace",
                "import",
                downstream_nb_path,
                "--file",
                str(downstream_nb),
                "--language",
                "PYTHON",
                "--format",
                "SOURCE",
                "--overwrite",
                "--profile",
                args.profile,
            ]
        )
        _run(
            [
                "databricks",
                "fs",
                "cp",
                str(input_file),
                f"dbfs:{input_path}/events.json",
                "--overwrite",
                "--profile",
                args.profile,
            ]
        )

        upstream_pipeline_id = json.loads(
            _run(
                [
                    "databricks",
                    "pipelines",
                    "create",
                    "--json",
                    f"@{upstream_spec}",
                    "--profile",
                    args.profile,
                    "-o",
                    "json",
                ]
            )
        )["pipeline_id"]
        upstream_update_id = json.loads(
            _run(
                [
                    "databricks",
                    "pipelines",
                    "start-update",
                    upstream_pipeline_id,
                    "--cause",
                    "USER_ACTION",
                    "--profile",
                    args.profile,
                    "-o",
                    "json",
                ]
            )
        )["update_id"]
        _poll_update(args.profile, upstream_pipeline_id, upstream_update_id)

        downstream_pipeline_id = json.loads(
            _run(
                [
                    "databricks",
                    "pipelines",
                    "create",
                    "--json",
                    f"@{downstream_spec}",
                    "--profile",
                    args.profile,
                    "-o",
                    "json",
                ]
            )
        )["pipeline_id"]
        downstream_update_id = json.loads(
            _run(
                [
                    "databricks",
                    "pipelines",
                    "start-update",
                    downstream_pipeline_id,
                    "--cause",
                    "USER_ACTION",
                    "--profile",
                    args.profile,
                    "-o",
                    "json",
                ]
            )
        )["update_id"]
        _poll_update(args.profile, downstream_pipeline_id, downstream_update_id)

    print(
        json.dumps(
            {
                "run_id": args.run_id,
                "upstream_pipeline_id": upstream_pipeline_id,
                "downstream_pipeline_id": downstream_pipeline_id,
                "upstream_update_id": upstream_update_id,
                "downstream_update_id": downstream_update_id,
                "upstream_service_name": upstream_service,
                "downstream_service_name": downstream_service,
                "upstream_table_fqn": upstream_fqn,
                "downstream_table_fqn": downstream_fqn,
                "input_path": input_path,
                "workspace_folder": args.workspace_folder,
                "traces_table": traces_table,
                "logs_table": logs_table,
                "metrics_table": metrics_table,
                "dashboard_queries_path": str(THIS_DIR / "dashboard_queries.sql"),
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
