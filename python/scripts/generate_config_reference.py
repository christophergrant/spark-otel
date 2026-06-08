#!/usr/bin/env python3
"""Generate the config model and optional dependency reference."""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from pathlib import Path
from typing import Any

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python 3.10 fallback
    import tomli as tomllib  # type: ignore[no-redef]

PROJECT_DIR = Path(__file__).resolve().parents[1]
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))


def generate_reference(project_dir: Path) -> str:
    pyproject = tomllib.loads((project_dir / "pyproject.toml").read_text())
    lines: list[str] = [
        "# Generated Config Reference",
        "",
        "This file is generated from `pyspark_otel.config` dataclasses and `pyproject.toml`.",
        "Run `python scripts/generate_config_reference.py --check docs/generated/config-reference.md` to verify it.",
        "",
        "## Config Models",
        "",
    ]
    for cls in _config_classes():
        lines.extend(_class_section(cls))
    lines.extend(_dependency_section(pyproject))
    return "\n".join(lines).rstrip() + "\n"


def _config_classes() -> tuple[type, ...]:
    from pyspark_otel.config import (
        DatabricksTables,
        OtelAuthConfig,
        OtelConfig,
        OtlpExporterDestination,
        OtlpTransportConfig,
    )

    return (
        DatabricksTables,
        OtelAuthConfig,
        OtlpTransportConfig,
        OtlpExporterDestination,
        OtelConfig,
    )


def _class_section(cls: type) -> list[str]:
    type_hints = getattr(cls, "__annotations__", {})
    lines = [
        f"### `{cls.__name__}`",
        "",
        (cls.__doc__ or "").strip().splitlines()[0],
        "",
        "| Field | Type | Default | Secret |",
        "| --- | --- | --- | --- |",
    ]
    for field in dataclasses.fields(cls):
        default = _field_default(field)
        type_name = _markdown_code(_type_name(type_hints.get(field.name, field.type)))
        secret = "yes" if field.repr is False else "no"
        lines.append(f"| `{field.name}` | {type_name} | {default} | {secret} |")
    lines.append("")
    return lines


def _field_default(field: dataclasses.Field[Any]) -> str:
    if field.default is not dataclasses.MISSING:
        return _markdown_code(repr(field.default))
    if field.default_factory is not dataclasses.MISSING:  # type: ignore[attr-defined]
        factory = field.default_factory  # type: ignore[attr-defined]
        name = getattr(factory, "__name__", factory.__class__.__name__)
        return _markdown_code(f"{name}()")
    return "-"


def _type_name(value: Any) -> str:
    text = str(value)
    text = text.replace("collections.abc.", "")
    text = text.replace("typing.", "")
    text = text.replace("<class '", "")
    text = text.replace("'>", "")
    text = text.replace("pyspark_otel._config_models.", "")
    return text


def _markdown_code(value: str) -> str:
    return "`" + value.replace("|", "\\|") + "`"


def _dependency_section(pyproject: dict[str, Any]) -> list[str]:
    project = pyproject.get("project", {})
    optional = project.get("optional-dependencies", {})
    groups = pyproject.get("dependency-groups", {})
    lines = ["## Optional Dependencies", "", "| Extra | Packages |", "| --- | --- |"]
    for name in sorted(optional):
        lines.append(f"| `{name}` | {_format_dependency_list(optional[name])} |")
    lines.extend(["", "## Dependency Groups", "", "| Group | Packages |", "| --- | --- |"])
    for name in sorted(groups):
        lines.append(f"| `{name}` | {_format_dependency_list(groups[name])} |")
    return lines


def _format_dependency_list(values: list[str]) -> str:
    return "<br>".join(f"`{value}`" for value in values) or "-"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", help="Fail if generated output differs from this file.")
    parser.add_argument("--json", action="store_true", help="Emit a compact machine-readable dependency summary.")
    args = parser.parse_args(argv)

    project_dir = PROJECT_DIR
    output = generate_reference(project_dir)
    if args.json:
        pyproject = tomllib.loads((project_dir / "pyproject.toml").read_text())
        print(
            json.dumps(
                {
                    "optional_dependencies": pyproject["project"].get("optional-dependencies", {}),
                    "dependency_groups": pyproject.get("dependency-groups", {}),
                },
                indent=2,
                sort_keys=True,
            )
        )
        return 0
    if args.check:
        expected_path = Path(args.check)
        expected = expected_path.read_text() if expected_path.exists() else ""
        if expected != output:
            print(f"{expected_path} is out of date", file=sys.stderr)
            return 1
        return 0
    print(output, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
