"""Shared argument handling for Python auto-instrumentation entrypoints."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

INSTRUMENT_OPTION_NAMES = (
    "destination",
    "endpoint",
    "service_name",
    "create_spans",
    "create_tables",
    "validation",
    "console",
    "export_interval_millis",
    "failure_log_dir",
    "failure_min_level",
    "config",
    "signals",
    "privacy",
    "capture_sql_text",
    "capture_paths",
    "capture_plan_fingerprint",
    "capture_plan_literal_fingerprint",
    "sample_rate",
    "max_spans_per_session",
    "max_attribute_bytes",
)

CONFIG_OPTION_NAMES = (
    "destination",
    "endpoint",
    "service_name",
    "create_tables",
    "config",
    "signals",
)

_INSTRUMENT_OPTION_DEFAULTS = {
    "destination": None,
    "endpoint": None,
    "service_name": None,
    "create_spans": None,
    "create_tables": True,
    "validation": "off",
    "console": False,
    "export_interval_millis": None,
    "failure_log_dir": None,
    "failure_min_level": None,
    "config": None,
    "signals": None,
    "privacy": None,
    "capture_sql_text": None,
    "capture_paths": None,
    "capture_plan_fingerprint": None,
    "capture_plan_literal_fingerprint": None,
    "sample_rate": None,
    "max_spans_per_session": None,
    "max_attribute_bytes": None,
}


@dataclass(frozen=True)
class InstrumentOptions:
    """Normalized options shared by startup and instrumentation entrypoints."""

    destination: Any = None
    endpoint: Any = None
    service_name: Any = None
    create_spans: Any = None
    create_tables: Any = True
    validation: str = "off"
    console: Any = False
    export_interval_millis: Any = None
    failure_log_dir: Any = None
    failure_min_level: Any = None
    config: Any = None
    signals: Any = None
    privacy: Any = None
    capture_sql_text: Any = None
    capture_paths: Any = None
    capture_plan_fingerprint: Any = None
    capture_plan_literal_fingerprint: Any = None
    sample_rate: Any = None
    max_spans_per_session: Any = None
    max_attribute_bytes: Any = None

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any], *, validate_unknown: bool = False) -> InstrumentOptions:
        if validate_unknown:
            unknown = sorted(set(values) - set(INSTRUMENT_OPTION_NAMES))
            if unknown:
                raise TypeError(f"Unsupported instrumentation option(s): {', '.join(unknown)}")
        return cls(**{name: values.get(name, default) for name, default in _INSTRUMENT_OPTION_DEFAULTS.items()})

    def as_kwargs(self) -> dict[str, Any]:
        return {name: getattr(self, name) for name in INSTRUMENT_OPTION_NAMES}


def instrument_kwargs(values: Mapping[str, Any], *, validate_unknown: bool = False) -> dict[str, Any]:
    """Return keyword arguments accepted by ``auto.instrument``."""
    return InstrumentOptions.from_mapping(values, validate_unknown=validate_unknown).as_kwargs()


def config_kwargs(values: Mapping[str, Any]) -> dict[str, Any]:
    """Return keyword arguments accepted by ``runtime_config.resolve_config``."""
    return {name: values.get(name) for name in CONFIG_OPTION_NAMES}


def resolve_validation_mode(validation: str | None = "off") -> tuple[bool, bool]:
    """Return ``(probe, raise_on_failure)`` for a public validation mode."""
    if validation is None:
        validation = "off"
    if not isinstance(validation, str):
        raise TypeError("validation must be one of 'off', 'warn', or 'raise'")
    normalized = validation.strip().lower()
    if normalized == "off":
        return False, False
    if normalized == "warn":
        return True, False
    if normalized == "raise":
        return True, True
    raise ValueError("validation must be one of 'off', 'warn', or 'raise'")


def validation_requires_raise(validation: str | None = "off") -> bool:
    """Return whether setup validation should raise instead of warn."""
    return resolve_validation_mode(validation)[1]
