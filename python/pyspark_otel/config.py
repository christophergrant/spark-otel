"""Shared configuration models and parsing helpers for pyspark_otel.

Four main classes:

- ``DatabricksTables`` — UC table names for traces/logs/metrics routing.
- ``OtelAuthConfig`` — Authentication settings (OAuth, bearer, basic, headers).
- ``OtlpTransportConfig`` — OTLP transport settings (compression, TLS files).
- ``OtelConfig`` — Top-level config combining endpoint, tables, auth, and options.
  Construct directly for explicit configs, or use the factory classmethods
  (``for_unity_catalog``, ``for_otel_endpoint``) for common routing patterns.
"""

# ruff: noqa: F401

from collections.abc import Callable
from dataclasses import dataclass
from importlib import import_module

from pyspark_otel._config_models import (
    DatabricksTables,
    OtelAuthConfig,
    OtelConfig,
    OtlpExporterDestination,
    OtlpTransportConfig,
    ResolvedAuthSettings,
    ResolvedRuntimeConfig,
    ResolvedRuntimeTarget,
    _validate_uc_table_name,
    clean_mapping,
    ensure_auth_config,
    ensure_extra_exporters_config,
    ensure_tables_config,
    ensure_transport_config,
)
from pyspark_otel._config_utils import (
    bool_from_str,
    coalesce_str,
    conf_get,
    databricks_profile_settings,
    databricks_sdk_host,
    first_conf_value,
    normalize_auth_mode,
    normalize_signal_names,
    otlp_signal_endpoint,
    parse_otlp_headers,
    resolve_databricks_profile,
    workspace_to_otlp_endpoint,
)
from pyspark_otel._config_utils import (
    canonical_workspace_host as _canonical_workspace_host,
)
from pyspark_otel._config_utils import (
    clean_str as _clean_str,
)


@dataclass(frozen=True)
class ValidationResult:
    """Result of :func:`validate_config`."""

    ok: bool
    endpoint: str
    auth_ok: bool
    endpoint_ok: bool
    tables: dict[str, str]
    errors: list[str]

    def __str__(self) -> str:
        if self.ok:
            return f"OK — endpoint={self.endpoint} tables={self.tables}"
        return "FAILED:\n" + "\n".join(f"  - {e}" for e in self.errors)


class OtelConfigError(Exception):
    """Raised by :meth:`OtelHandle.validate` when ``validation="raise"`` and validation fails."""

    def __init__(self, result: "ValidationResult"):
        self.result = result
        super().__init__(str(result))


class OtelHandle:
    """Handle returned by ``instrument``, ``configure_log_export``, etc.

    Holds the resolved config and spark session reference so ``.validate()``
    can re-check connectivity at any time.

    Example::

        handle = instrument(spark, destination="my_catalog.otel", validation="warn")
        # ↑ probes on setup and logs a warning if endpoint/auth fails

        handle.validate(validation="raise")
        # ↑ re-validates and raises OtelConfigError if broken
    """

    def __init__(
        self,
        spark_session,
        config: "OtelConfig",
        *,
        name: str = "spark-otel",
        close_callback: Callable[[], None] | None = None,
    ):
        self._spark = spark_session
        self._config = config
        self._name = name
        self._close_callback = close_callback
        self._closed = False
        self._last_result: ValidationResult | None = None

    @property
    def config(self) -> "OtelConfig":
        return self._config

    def validate(self, *, validation: str = "off") -> "ValidationResult":
        """Check endpoint connectivity and auth.

        Args:
            validation: ``"off"``, ``"warn"``, or ``"raise"``.

        Returns:
            :class:`ValidationResult` with detailed pass/fail info.
        """
        from pyspark_otel._instrument_options import validation_requires_raise

        raise_on_error = validation_requires_raise(validation)
        result = import_module("pyspark_otel.validation").validate_config(self._spark, config=self._config)
        self._last_result = result
        if not result.ok:
            if raise_on_error:
                raise OtelConfigError(result)
        return result

    @property
    def closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        """Release instrumentation owned by this handle."""
        if self._closed:
            return
        self._closed = True
        if self._close_callback is not None:
            self._close_callback()

    def shutdown(self) -> None:
        """Alias for :meth:`close`."""
        self.close()

    def __enter__(self) -> "OtelHandle":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.close()
        return False

    def _auto_validate(self, *, raise_on_error: bool = False) -> None:
        """Called automatically on setup. Logs warning on failure. Raises if raise_on_error."""
        import logging as _logging

        _logger = _logging.getLogger("pyspark.otel")
        try:
            result = self.validate()
            if result.ok:
                _logger.info(
                    "%s: connected to %s — tables=%s",
                    self._name,
                    result.endpoint,
                    result.tables,
                )
            else:
                for err in result.errors:
                    _logger.warning("%s: %s", self._name, err)
                if raise_on_error:
                    raise OtelConfigError(result)
                _logger.warning(
                    "%s: telemetry may not be exported.",
                    self._name,
                )
        except OtelConfigError:
            raise
        except Exception as e:
            if raise_on_error:
                raise
            _logger.debug("%s: validation skipped: %s", self._name, e)

    def __repr__(self) -> str:
        status = "ok" if self._last_result and self._last_result.ok else "unvalidated"
        return f"<OtelHandle {self._name} endpoint={self._config.endpoint!r} {status}>"
