#!/usr/bin/env python3
"""Summarize release-gate coverage from release_gate/gates.json."""

from __future__ import annotations

import argparse
import json
from pathlib import Path


def load_summary(manifest_path: Path) -> dict[str, object]:
    data = json.loads(manifest_path.read_text())
    gate_dir = manifest_path.parent
    rows = []
    for gate in data.get("gates", []):
        missing_files = [task for task in gate.get("tasks", []) if not (gate_dir / task).exists()]
        missing_contract = [field for field in ("outputs", "markers") if not gate.get(field)]
        if missing_files:
            status = "missing-files"
        elif missing_contract:
            status = "missing-contract"
        else:
            status = "ready"
        rows.append(
            {
                "name": gate["name"],
                "compute": gate.get("compute", []),
                "description": gate.get("description", ""),
                "status": status,
                "command": gate.get("command", []),
                "tasks": gate.get("tasks", []),
                "missing_files": missing_files,
                "missing_contract": missing_contract,
                "required_inputs": gate.get("required_inputs", []),
                "optional_inputs": gate.get("optional_inputs", []),
                "outputs": gate.get("outputs", []),
                "markers": gate.get("markers", []),
            }
        )
    return {"schema_version": data.get("schema_version", 1), "gates": rows}


def _print_markdown(summary: dict[str, object]) -> None:
    print("| Gate | Status | Compute | Tasks | Outputs | Markers | Command | Missing |")
    print("| --- | --- | --- | ---: | --- | --- | --- | --- |")
    for gate in summary["gates"]:
        print(
            "| {name} | {status} | {compute} | {tasks} | {outputs} | {markers} | `{command}` | {missing} |".format(
                name=gate["name"],
                status=gate["status"],
                compute=", ".join(gate["compute"]),
                tasks=len(gate["tasks"]),
                outputs=", ".join(gate["outputs"]),
                markers=", ".join(gate["markers"]),
                command=" ".join(gate["command"]),
                missing=", ".join(gate["missing_files"] + gate["missing_contract"]) or "-",
            )
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", default="release_gate/gates.json", help="Path to the gate manifest.")
    parser.add_argument("--json", action="store_true", help="Emit machine-readable JSON.")
    args = parser.parse_args(argv)

    summary = load_summary(Path(args.manifest))
    if args.json:
        print(json.dumps(summary, indent=2, sort_keys=True))
    else:
        _print_markdown(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
