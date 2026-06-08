"""Package version shared by instrumentation scope metadata."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

try:  # Python 3.11+
    import tomllib
except ImportError:  # pragma: no cover - Python 3.10 fallback
    import tomli as tomllib


def _version_from_pyproject() -> str:
    pyproject = Path(__file__).resolve().parents[1] / "pyproject.toml"
    try:
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError):
        return "0+unknown"
    return str(data.get("project", {}).get("version") or "0+unknown")


try:
    __version__ = version("pyspark-otel")
except PackageNotFoundError:  # pragma: no cover - source checkout fallback
    __version__ = _version_from_pyproject()
