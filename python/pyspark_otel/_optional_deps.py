"""Shared wording for optional runtime dependency gaps."""

from __future__ import annotations

from collections.abc import Sequence

_EXTRA_INSTALLS = {
    "connect": "pyspark-otel[connect]",
    "databricks": "pyspark-otel[databricks]",
    "grpc": "pyspark-otel[grpc]",
    "spark": "pyspark-otel[spark]",
    "zerobus": "pyspark-otel[zerobus]",
}


def optional_dependency_message(
    feature: str,
    *,
    extra: str | None = None,
    packages: Sequence[str] = (),
) -> str:
    """Return a user-facing message for a missing optional dependency."""
    package_text = f" ({', '.join(packages)})" if packages else ""
    if extra is None:
        return f"{feature} requires package support that is missing{package_text}; reinstall pyspark-otel."
    install = _EXTRA_INSTALLS.get(extra, f"pyspark-otel[{extra}]")
    return f"{feature} requires optional dependencies{package_text}; install `{install}`."


def optional_dependency_skip_reason(
    feature: str,
    *,
    extra: str | None = None,
    packages: Sequence[str] = (),
) -> str:
    """Return a pytest-friendly skip reason using the same wording as runtime errors."""
    return optional_dependency_message(feature, extra=extra, packages=packages)
