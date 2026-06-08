"""Auto-instrument PySpark calls and propagate OTel context to Spark."""

import functools
import importlib
import logging
import os
import random
import threading
from collections.abc import Sequence
from dataclasses import dataclass, replace

from opentelemetry import trace
from opentelemetry.trace import SpanKind

from pyspark_otel._instrument_options import config_kwargs, resolve_validation_mode
from pyspark_otel._instrumentation_core import (
    call_with_instrumentation_context,
    resolve_tracer,
)
from pyspark_otel._otel_scope import get_meter as _schema_get_meter
from pyspark_otel._otel_scope import get_meter_from_provider
from pyspark_otel._patching import patch_method, restore_originals
from pyspark_otel.config import DatabricksTables, OtelConfig, OtelHandle, normalize_signal_names
from pyspark_otel.config import conf_get as _conf_get
from pyspark_otel.hooks import (
    apply_attribute_filter,
    reset_instrumentation_hooks,
)
from pyspark_otel.plan_fingerprint import (
    PlanFingerprintPolicy,
    plan_fingerprint_attributes_from_dataframe,
    plan_fingerprint_policy_from_config,
)
from pyspark_otel.telemetry_policy import TelemetryPolicy, sanitize_telemetry_attributes, telemetry_policy_from_config

_logger = logging.getLogger("pyspark.otel.auto")

_SIGNAL_EXPORTS = (
    ("traces", "pyspark_otel.trace_export", "_configure_trace_export", "unconfigure_trace_export"),
    ("logs", "pyspark_otel.log_export", "_configure_log_export", "unconfigure_log_export"),
    ("metrics", "pyspark_otel.metric_export", "_configure_metric_export", "unconfigure_metric_export"),
)
_DATAFRAME_ACTIONS = (
    "collect", "count", "first", "head", "take", "tail",
    "toPandas", "toArrow", "toLocalIterator",
    "show", "foreach", "foreachPartition",
    "isEmpty", "approxQuantile", "corr", "cov",
)
_DATAFRAME_WRITER_ACTIONS = (
    "save", "saveAsTable", "insertInto",
    "csv", "json", "parquet", "orc", "text", "xml", "excel", "jdbc",
)
_DATAFRAME_WRITER_V2_ACTIONS = (
    "create", "replace", "createOrReplace", "append", "overwrite", "overwritePartitions",
)

@dataclass(frozen=True)
class FailureLogRoutingPlan:
    """Resolved failure-log routing returned on an instrumentation plan."""

    enabled: bool
    normal: str
    failure: tuple[str, ...]
    failure_log_dir: str | None
    failure_min_level: str

    def as_dict(self) -> dict[str, object]:
        return {
            "enabled": self.enabled,
            "normal": self.normal,
            "failure": self.failure,
            "failure_log_dir": self.failure_log_dir,
            "failure_min_level": self.failure_min_level,
        }


@dataclass(frozen=True)
class InstrumentationPlan:
    """Resolved instrumentation plan returned by ``explain_config``."""

    endpoint: str
    protocol: str
    exporter: str
    console: bool
    service_name: str
    tables: dict[str, str]
    signals: tuple[str, ...]
    auth_mode: str
    create_spans: bool
    create_tables: bool
    validation_probe: bool
    privacy: str
    capture_sql_text: bool
    capture_paths: bool
    capture_plan_fingerprint: bool
    capture_plan_literal_fingerprint: bool
    sample_rate: float
    max_spans_per_session: int | None
    max_attribute_bytes: int | None
    failure_log_routing: FailureLogRoutingPlan
    runtime_surface: str
    backend_otel_detected: bool
    config_resolution: dict[str, object]

    def as_dict(self) -> dict:
        return {
            "endpoint": self.endpoint,
            "protocol": self.protocol,
            "exporter": self.exporter,
            "console": self.console,
            "service_name": self.service_name,
            "tables": dict(self.tables),
            "signals": self.signals,
            "auth_mode": self.auth_mode,
            "create_spans": self.create_spans,
            "create_tables": self.create_tables,
            "validation_probe": self.validation_probe,
            "privacy": self.privacy,
            "capture_sql_text": self.capture_sql_text,
            "capture_paths": self.capture_paths,
            "capture_plan_fingerprint": self.capture_plan_fingerprint,
            "capture_plan_literal_fingerprint": self.capture_plan_literal_fingerprint,
            "sample_rate": self.sample_rate,
            "max_spans_per_session": self.max_spans_per_session,
            "max_attribute_bytes": self.max_attribute_bytes,
            "failure_log_routing": self.failure_log_routing.as_dict(),
            "runtime_surface": self.runtime_surface,
            "backend_otel_detected": self.backend_otel_detected,
            "config_resolution": dict(self.config_resolution),
        }


class _InstrumentationState:
    """Mutable instrumentation state, encapsulated for testability."""

    __slots__ = (
        "lock",
        "tracer",
        "meter",
        "operation_counter",
        "instrumented",
        "session_id",
        "config",
        "originals",
        "create_spans",
        "plan_fingerprint_policy",
        "telemetry_policy",
        "enabled_signals",
        "console",
        "log_export_options",
        "export_interval_millis",
        "sample_rate",
        "max_spans_per_session",
        "max_attribute_bytes",
        "span_count",
    )

    def __init__(self):
        self.lock = threading.Lock()
        self.tracer = None
        self.meter = None
        self.operation_counter = None
        self.instrumented = False
        self.session_id = None  # id() of the SparkSession we instrumented
        self.config: OtelConfig | None = None
        self.originals: list[tuple] = []  # (obj, attr_name, original_method)
        self.create_spans = False
        self.plan_fingerprint_policy = None
        self.telemetry_policy = None
        self.enabled_signals = ("traces",)
        self.console = False
        self.log_export_options = {}
        self.export_interval_millis = None
        self.sample_rate = 1.0
        self.max_spans_per_session = None
        self.max_attribute_bytes = None
        self.span_count = 0

    def reset(self):
        """Restore all mutable state to defaults (used by uninstrument and tests)."""
        restore_originals(self.originals)
        self.tracer = None
        self.meter = None
        self.operation_counter = None
        self.instrumented = False
        self.session_id = None
        self.config = None
        self.create_spans = False
        self.plan_fingerprint_policy = None
        self.telemetry_policy = None
        self.enabled_signals = ("traces",)
        self.console = False
        self.log_export_options = {}
        self.export_interval_millis = None
        self.sample_rate = 1.0
        self.max_spans_per_session = None
        self.max_attribute_bytes = None
        self.span_count = 0


_state = _InstrumentationState()


def _state_snapshot_locked() -> dict[str, object]:
    """Capture mutable instrumentation state while ``_state.lock`` is held."""
    return {
        "tracer": _state.tracer,
        "meter": _state.meter,
        "operation_counter": _state.operation_counter,
        "instrumented": _state.instrumented,
        "session_id": _state.session_id,
        "config": _state.config,
        "originals_len": len(_state.originals),
        "create_spans": _state.create_spans,
        "plan_fingerprint_policy": _state.plan_fingerprint_policy,
        "telemetry_policy": _state.telemetry_policy,
        "enabled_signals": _state.enabled_signals,
        "console": _state.console,
        "log_export_options": _state.log_export_options,
        "export_interval_millis": _state.export_interval_millis,
        "sample_rate": _state.sample_rate,
        "max_spans_per_session": _state.max_spans_per_session,
        "max_attribute_bytes": _state.max_attribute_bytes,
        "span_count": _state.span_count,
    }


def _restore_state_snapshot_locked(snapshot: dict[str, object]) -> None:
    """Restore mutable instrumentation state after failed reinstrumentation."""
    originals_len = int(snapshot["originals_len"])
    new_originals = _state.originals[originals_len:]
    if new_originals:
        restore_originals(new_originals, ignore_errors=True)
        del _state.originals[originals_len:]
    _state.tracer = snapshot["tracer"]
    _state.meter = snapshot["meter"]
    _state.operation_counter = snapshot["operation_counter"]
    _state.instrumented = bool(snapshot["instrumented"])
    _state.session_id = snapshot["session_id"]
    _state.config = snapshot["config"]
    _state.create_spans = bool(snapshot["create_spans"])
    _state.plan_fingerprint_policy = snapshot["plan_fingerprint_policy"]
    _state.telemetry_policy = snapshot["telemetry_policy"]
    _state.enabled_signals = snapshot["enabled_signals"]
    _state.console = bool(snapshot["console"])
    _state.log_export_options = snapshot["log_export_options"]
    _state.export_interval_millis = snapshot["export_interval_millis"]
    _state.sample_rate = snapshot["sample_rate"]
    _state.max_spans_per_session = snapshot["max_spans_per_session"]
    _state.max_attribute_bytes = snapshot["max_attribute_bytes"]
    _state.span_count = int(snapshot["span_count"])


_JVM_SIGNAL_OWNERSHIP_MARKERS = (
    ("spark.extraListeners", "com.databrickslabs.otel.spark.OtelSparkListener"),
    ("spark.sql.queryExecutionListeners", "com.databrickslabs.otel.spark.OtelQueryExecutionListener"),
    ("spark.plugins", "com.databrickslabs.otel.spark.OtelLogPlugin"),
    ("spark.plugins", "com.databrickslabs.otel.spark.host.HostMetricsPlugin"),
    ("spark.plugins", "com.databrickslabs.otel.spark.executor.OtelTaskPlugin"),
)


def _get_tracer():
    return resolve_tracer(
        "pyspark.otel.auto",
        cached_getter=lambda: _state.tracer,
        cached_setter=lambda tracer: setattr(_state, "tracer", tracer),
        lock=_state.lock,
        tracer_provider_getter=trace.get_tracer_provider,
    )


def _get_meter():
    try:
        from pyspark_otel.metric_export import _current_meter_provider

        provider = _current_meter_provider()
        if provider is not None:
            return get_meter_from_provider(provider, "pyspark.otel.auto")
    except Exception:
        pass

    with _state.lock:
        if _state.meter is None:
            _state.meter = _schema_get_meter("pyspark.otel.auto")
        return _state.meter


def _get_operation_counter():
    counter = _state.operation_counter
    if counter is not None:
        return counter
    meter = _get_meter()
    with _state.lock:
        if _state.operation_counter is None:
            _state.operation_counter = meter.create_counter(
                "spark.client.operation.count",
                unit="{operation}",
                description="Count of Spark client operations observed by pyspark-otel auto instrumentation.",
            )
        return _state.operation_counter


def _record_operation(operation: str | None, *, status: str) -> None:
    if not operation:
        return
    config = _state.config
    if config is None or "metrics" not in _state.enabled_signals:
        return
    try:
        _get_operation_counter().add(
            1,
            {
                "spark.operation": operation,
                "spark.operation.status": status,
            },
        )
    except Exception:
        _logger.debug("Could not record Spark operation metric", exc_info=True)


def _session_has_backend_otel(spark_session) -> bool:
    """Return True when a backend JVM listener/plugin already owns logs/metrics."""
    if spark_session is None:
        return False
    for conf_key, marker in _JVM_SIGNAL_OWNERSHIP_MARKERS:
        if marker in _conf_get(spark_session, conf_key):
            return True
    return False


def _normalize_signal_selection(signals: Sequence[str] | str | None) -> tuple[str, ...] | None:
    if signals is None:
        return None
    normalized = normalize_signal_names(signals)
    if not normalized:
        raise ValueError("signals must include at least one of: traces, metrics, logs")
    return normalized


def _default_signals_for_config(config: OtelConfig) -> tuple[str, ...]:
    enabled = ["traces"]
    if config.tables.metrics:
        enabled.append("metrics")
    if config.tables.logs:
        enabled.append("logs")
    return tuple(enabled)


def _provider_signals_for_session(
    spark_session,
    config: OtelConfig,
    requested_signals: Sequence[str] | str | None,
    *,
    console: bool = False,
) -> tuple[str, ...]:
    explicit = _normalize_signal_selection(requested_signals)
    default_signals = ("traces", "metrics", "logs") if console else _default_signals_for_config(config)
    enabled = tuple(explicit or default_signals)
    if _session_has_backend_otel(spark_session):
        enabled = tuple(signal for signal in enabled if signal == "traces")
    return enabled


def _log_export_options_from_values(values: dict) -> dict:
    options = {}
    if values.get("failure_log_dir") is not None:
        options["failure_log_dir"] = values["failure_log_dir"]
    if values.get("failure_min_level") is not None:
        options["failure_min_level"] = values["failure_min_level"]
    return options


def _level_name(level: int) -> str:
    name = logging.getLevelName(level)
    return name if isinstance(name, str) else str(level)


def _resolve_failure_log_routing(
    spark_session,
    options: dict,
    signals: tuple[str, ...],
    *,
    console: bool = False,
    otlp_enabled: bool = True,
) -> FailureLogRoutingPlan:
    from pyspark_otel.log_export import (
        _resolve_failure_log_dir,
        _resolve_failure_min_level,
    )

    logs_enabled = "logs" in signals
    failure_log_dir = _resolve_failure_log_dir(spark_session, options.get("failure_log_dir"))
    failure_min_level = _resolve_failure_min_level(spark_session, options.get("failure_min_level"))
    if console and logs_enabled and not otlp_enabled:
        return FailureLogRoutingPlan(
            enabled=True,
            normal="console",
            failure=("console",),
            failure_log_dir=None,
            failure_min_level=_level_name(failure_min_level),
        )
    if console and logs_enabled:
        return FailureLogRoutingPlan(
            enabled=True,
            normal="otlp+console",
            failure=("otlp", "console", "volume") if failure_log_dir else ("otlp", "console"),
            failure_log_dir=failure_log_dir,
            failure_min_level=_level_name(failure_min_level),
        )
    if not logs_enabled:
        return FailureLogRoutingPlan(
            enabled=False,
            normal="disabled",
            failure=(),
            failure_log_dir=failure_log_dir,
            failure_min_level=_level_name(failure_min_level),
        )
    if failure_log_dir:
        failure_route = ("sync_otlp", "volume")
        normal_route = "batch_otlp_below_failure"
    else:
        failure_route = ("batch_otlp",)
        normal_route = "batch_otlp"
    return FailureLogRoutingPlan(
        enabled=True,
        normal=normal_route,
        failure=failure_route,
        failure_log_dir=failure_log_dir,
        failure_min_level=_level_name(failure_min_level),
    )


def _resolve_create_spans(spark_session, create_spans: bool | None, *, is_connect: bool) -> bool:
    if create_spans is not None:
        return bool(create_spans)
    if not is_connect and _session_has_backend_otel(spark_session):
        return False
    return True


def _resolve_telemetry_policy(
    spark_session,
    *,
    privacy: str | None,
    capture_sql_text: bool | None,
    capture_paths: bool | None,
) -> tuple[TelemetryPolicy, str]:
    base = telemetry_policy_from_config(spark_session)
    privacy_mode = str(privacy or "config").strip().lower()
    if privacy_mode in {"", "config", "default"}:
        sql_text = base.capture_sql_text
        paths = base.capture_paths
        resolved_privacy = "config"
    elif privacy_mode == "safe":
        sql_text = False
        paths = False
        resolved_privacy = "safe"
    elif privacy_mode == "full":
        sql_text = True
        paths = True
        resolved_privacy = "full"
    else:
        raise ValueError("privacy must be one of: config, safe, full")

    if capture_sql_text is not None:
        sql_text = bool(capture_sql_text)
    if capture_paths is not None:
        paths = bool(capture_paths)
    return TelemetryPolicy(capture_sql_text=sql_text, capture_paths=paths), resolved_privacy


def _resolve_plan_policy(
    spark_session,
    *,
    capture_plan_fingerprint: bool | None,
    capture_plan_literal_fingerprint: bool | None,
) -> PlanFingerprintPolicy:
    policy = plan_fingerprint_policy_from_config(spark_session)
    if capture_plan_fingerprint is not None:
        policy = replace(policy, capture=bool(capture_plan_fingerprint))
    if capture_plan_literal_fingerprint is not None:
        policy = replace(
            policy,
            capture_literal_fingerprint=bool(capture_plan_literal_fingerprint),
        )
    return policy


def _resolve_sample_rate(value) -> float:
    if value is None:
        return 1.0
    try:
        sample_rate = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("sample_rate must be between 0.0 and 1.0") from exc
    if sample_rate < 0.0 or sample_rate > 1.0:
        raise ValueError("sample_rate must be between 0.0 and 1.0")
    return sample_rate


def _resolve_non_negative_int(value, *, name: str) -> int | None:
    if value is None:
        return None
    try:
        resolved = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a non-negative integer") from exc
    if resolved < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    return resolved


def _resolve_span_budget(options: dict) -> tuple[float, int | None, int | None]:
    return (
        _resolve_sample_rate(options.get("sample_rate")),
        _resolve_non_negative_int(options.get("max_spans_per_session"), name="max_spans_per_session"),
        _resolve_non_negative_int(options.get("max_attribute_bytes"), name="max_attribute_bytes"),
    )


def _runtime_surface(spark_session, *, is_connect: bool, backend_otel: bool) -> str:
    if is_connect:
        return "spark-connect"
    if backend_otel:
        return "classic-with-jvm-otel"
    return "spark"


def _trace_only_config(config: OtelConfig) -> OtelConfig:
    if not config.tables.logs and not config.tables.metrics:
        return config
    return replace(
        config,
        tables=DatabricksTables(
            traces=config.tables.traces,
            logs="",
            metrics="",
        ),
    )


def _console_config_from_options(spark_session, options: dict) -> OtelConfig:
    explicit_config = options.get("config")
    service_name = (
        str(options.get("service_name") or "").strip()
        or str(getattr(explicit_config, "service_name", "") or "").strip()
        or _conf_get(spark_session, "spark.otel.service.name", "")
        or os.getenv("PYSPARK_OTEL_SERVICE_NAME", "").strip()
        or os.getenv("OTEL_SERVICE_NAME", "").strip()
        or "spark"
    )
    return OtelConfig(service_name=service_name)


def _console_config_resolution(config: OtelConfig) -> dict[str, object]:
    from pyspark_otel.runtime_config import CONFIG_SOURCE_PRECEDENCE

    return {
        "precedence": CONFIG_SOURCE_PRECEDENCE,
        "sources": {
            "endpoint": "console",
            "profile": "defaults",
            "service_name": "kwargs" if config.service_name and config.service_name != "spark" else "defaults",
            "tables": "console",
            "auth": "defaults",
            "transport": "defaults",
            "extra_exporters": "defaults",
        },
        "endpoint": "",
        "profile": "",
        "protocol": "",
        "service_name": config.service_name or "spark",
        "tables": {},
        "auth_mode": "auto",
        "extra_exporters": 0,
        "signals": None,
        "table_creation_requested": False,
    }


def _console_enabled(options: dict) -> bool:
    return bool(options.get("console"))


def _otlp_enabled_for_console_mode(spark_session, options: dict) -> bool:
    if not _console_enabled(options):
        return True
    from pyspark_otel._export_common import _has_explicit_standalone_otlp_routing

    return _has_explicit_standalone_otlp_routing(
        spark_session,
        options.get("config"),
        destination=str(options.get("destination") or ""),
        endpoint=str(options.get("endpoint") or ""),
        profile="",
    )


def _sdk_config_for_session(spark_session, config: OtelConfig) -> OtelConfig:
    """Avoid duplicate Python log/metric exporters when the JVM already owns them."""
    if not _session_has_backend_otel(spark_session):
        return config
    trace_only = _trace_only_config(config)
    if trace_only != config:
        _logger.info(
            "Backend JVM OTel listener detected; Python auto-instrumentation will export traces only."
        )
    return trace_only


def _configure_providers(
    spark_session,
    config: OtelConfig,
    *,
    signals: Sequence[str] | str | None = None,
    export_interval_millis: int | None = None,
    log_export_options: dict | None = None,
    raise_on_error: bool = False,
    console: bool = False,
) -> None:
    """Set up trace/log/metric providers using standalone export path.

    Each standalone export function handles provider replacement if already
    configured, so this is safe to call multiple times.
    """
    from pyspark_otel._resource_build import build_resource

    resource = build_resource(spark_session, config.service_name or "spark")
    enabled_signals = set(_provider_signals_for_session(spark_session, config, signals, console=console))
    for signal, module_name, configure_name, _unconfigure_name in _SIGNAL_EXPORTS:
        if signal not in enabled_signals:
            continue
        extra_kwargs = {}
        if signal == "metrics":
            if export_interval_millis is not None:
                extra_kwargs["export_interval_millis"] = export_interval_millis
            elif console:
                extra_kwargs["export_interval_millis"] = 1000
        if signal == "logs" and log_export_options:
            extra_kwargs.update(log_export_options)
        if console:
            extra_kwargs["console"] = True
        _configure_provider(
            module_name,
            configure_name,
            spark_session,
            config,
            _logger.debug if signal == "traces" else _logger.warning,
            resource,
            strict=bool(raise_on_error),
            extra_kwargs=extra_kwargs,
        )


def _configure_providers_for_instrumentation(
    spark_session,
    config: OtelConfig,
    *,
    signals: Sequence[str] | str | None,
    export_interval_millis: int | None,
    log_export_options: dict,
    raise_on_error: bool = False,
    console: bool = False,
) -> None:
    kwargs = {"signals": signals}
    if export_interval_millis is not None:
        kwargs["export_interval_millis"] = export_interval_millis
    if log_export_options:
        kwargs["log_export_options"] = log_export_options
    if raise_on_error:
        kwargs["raise_on_error"] = True
    if console:
        kwargs["console"] = True
    _configure_providers(spark_session, config, **kwargs)


def _configure_provider(
    module_name: str,
    function_name: str,
    spark_session,
    config: OtelConfig,
    log_error,
    resource,
    *,
    strict: bool = False,
    extra_kwargs: dict | None = None,
) -> None:
    try:
        getattr(importlib.import_module(module_name), function_name)(
            spark_session,
            config=config,
            resource=resource,
            **(extra_kwargs or {}),
        )
    except Exception as e:
        signal = module_name.rsplit(".", 1)[-1].replace("_export", "")
        log_error("Could not configure %s export: %s", signal, e)
        if strict:
            raise


def _call_optional(module_name: str, function_name: str, *args, log_debug: str = "", **kwargs) -> bool:
    try:
        getattr(importlib.import_module(module_name), function_name)(*args, **kwargs)
        return True
    except Exception as e:
        if log_debug:
            _logger.debug(log_debug, e)
        return False


def _teardown_providers() -> None:
    """Tear down providers set up by instrument()."""
    for _signal, module_name, _configure_name, unconfigure_name in _SIGNAL_EXPORTS:
        _call_optional(module_name, unconfigure_name)


def _rollback_instrumentation_locked(spark_session=None) -> None:
    """Best-effort rollback after setup fails while the state lock is held."""
    if spark_session is not None:
        _call_optional("pyspark_otel.connect", "uninstrument_connect", spark_session)
    else:
        _call_optional("pyspark_otel.connect", "_reset")
    _teardown_providers()
    _unpatch_delta_lake_actions()
    _state.reset()
    reset_instrumentation_hooks()


def _validate_or_rollback(
    handle: OtelHandle,
    spark_session,
    *,
    validation_probe: bool,
    raise_on_error: bool,
) -> OtelHandle:
    if not validation_probe:
        return handle
    with _state.lock:
        try:
            handle._auto_validate(raise_on_error=bool(raise_on_error))
        except Exception:
            _rollback_instrumentation_locked(spark_session)
            raise
    return handle


def _is_session_instrumented(spark_session) -> bool:
    with _state.lock:
        return bool(_state.instrumented and _state.session_id == id(spark_session))


def _build_plan(
    spark_session,
    config: OtelConfig,
    *,
    signals: tuple[str, ...],
    create_spans: bool,
    create_tables: bool,
    validation_probe: bool,
    telemetry_policy: TelemetryPolicy,
    privacy: str,
    plan_policy: PlanFingerprintPolicy,
    sample_rate: float,
    max_spans_per_session: int | None,
    max_attribute_bytes: int | None,
    failure_log_routing: FailureLogRoutingPlan,
    is_connect: bool,
    backend_otel: bool,
    config_resolution: dict[str, object],
    console: bool = False,
    otlp_enabled: bool,
) -> InstrumentationPlan:
    exporter = "otlp"
    if console and otlp_enabled:
        exporter = "otlp+console"
    elif console:
        exporter = "console"
    return InstrumentationPlan(
        endpoint=config.endpoint,
        protocol=(config.protocol or "http/protobuf"),
        exporter=exporter,
        console=console,
        service_name=config.service_name or "spark",
        tables={key: value for key, value in config.tables.as_dict().items() if value},
        signals=signals,
        auth_mode=(config.auth.mode or "auto"),
        create_spans=create_spans,
        create_tables=create_tables,
        validation_probe=validation_probe,
        privacy=privacy,
        capture_sql_text=telemetry_policy.capture_sql_text,
        capture_paths=telemetry_policy.capture_paths,
        capture_plan_fingerprint=plan_policy.capture,
        capture_plan_literal_fingerprint=plan_policy.capture_literal_fingerprint,
        sample_rate=sample_rate,
        max_spans_per_session=max_spans_per_session,
        max_attribute_bytes=max_attribute_bytes,
        failure_log_routing=failure_log_routing,
        runtime_surface=_runtime_surface(spark_session, is_connect=is_connect, backend_otel=backend_otel),
        backend_otel_detected=backend_otel,
        config_resolution=config_resolution,
    )


def _resolve_instrumentation_plan(
    spark_session,
    *,
    options: dict,
    create_tables_for_resolution: bool,
) -> tuple[
    OtelConfig,
    OtelConfig,
    bool,
    bool,
    bool,
    tuple[str, ...],
    TelemetryPolicy,
    str,
    PlanFingerprintPolicy,
    float,
    int | None,
    int | None,
    bool,
    bool,
    InstrumentationPlan,
]:
    from pyspark_otel.runtime_config import resolve_config_report

    console = _console_enabled(options)
    otlp_enabled = _otlp_enabled_for_console_mode(spark_session, options)
    validation_probe, validation_raise = resolve_validation_mode(options.get("validation", "off"))
    if console and not otlp_enabled:
        validation_probe = False
        validation_raise = False
        resolved_config = _console_config_from_options(spark_session, options)
        config_resolution = _console_config_resolution(resolved_config)
    else:
        resolution = resolve_config_report(
            spark_session,
            **{
                **config_kwargs(options),
                "create_tables": create_tables_for_resolution,
            },
            raise_on_error=validation_raise,
        )
        resolved_config = resolution.config
        config_resolution = resolution.as_dict()
    is_connect = _is_connect_session(spark_session)
    backend_otel = _session_has_backend_otel(spark_session)
    sdk_config = _sdk_config_for_session(spark_session, resolved_config)
    resolved_create_spans = _resolve_create_spans(
        spark_session,
        options.get("create_spans"),
        is_connect=is_connect,
    )
    provider_signals = _provider_signals_for_session(
        spark_session,
        sdk_config,
        options.get("signals"),
        console=console,
    )
    telemetry_policy, privacy_mode = _resolve_telemetry_policy(
        spark_session,
        privacy=options.get("privacy"),
        capture_sql_text=options.get("capture_sql_text"),
        capture_paths=options.get("capture_paths"),
    )
    plan_policy = _resolve_plan_policy(
        spark_session,
        capture_plan_fingerprint=options.get("capture_plan_fingerprint"),
        capture_plan_literal_fingerprint=options.get("capture_plan_literal_fingerprint"),
    )
    sample_rate, max_spans_per_session, max_attribute_bytes = _resolve_span_budget(options)
    failure_log_routing = _resolve_failure_log_routing(
        spark_session,
        options,
        provider_signals,
        console=console,
        otlp_enabled=otlp_enabled,
    )
    plan = _build_plan(
        spark_session,
        resolved_config,
        signals=provider_signals,
        create_spans=resolved_create_spans,
        create_tables=bool(options.get("create_tables")) and otlp_enabled,
        validation_probe=validation_probe,
        telemetry_policy=telemetry_policy,
        privacy=privacy_mode,
        plan_policy=plan_policy,
        sample_rate=sample_rate,
        max_spans_per_session=max_spans_per_session,
        max_attribute_bytes=max_attribute_bytes,
        failure_log_routing=failure_log_routing,
        is_connect=is_connect,
        backend_otel=backend_otel,
        config_resolution=config_resolution,
        console=console,
        otlp_enabled=otlp_enabled,
    )
    return (
        resolved_config,
        sdk_config,
        is_connect,
        backend_otel,
        resolved_create_spans,
        provider_signals,
        telemetry_policy,
        privacy_mode,
        plan_policy,
        sample_rate,
        max_spans_per_session,
        max_attribute_bytes,
        validation_probe,
        validation_raise,
        plan,
    )


def _instrumentation_options(
    *,
    destination: str | None,
    endpoint: str | None,
    service_name: str | None,
    create_spans: bool | None,
    create_tables: bool,
    validation: str,
    console: bool = False,
    config: OtelConfig | None = None,
    signals: Sequence[str] | str | None = None,
    export_interval_millis: int | None = None,
    failure_log_dir: str | None = None,
    failure_min_level: int | str | None = None,
    privacy: str | None = None,
    capture_sql_text: bool | None = None,
    capture_paths: bool | None = None,
    capture_plan_fingerprint: bool | None = None,
    capture_plan_literal_fingerprint: bool | None = None,
    sample_rate: float | None = None,
    max_spans_per_session: int | None = None,
    max_attribute_bytes: int | None = None,
) -> dict[str, object]:
    return {
        "destination": destination,
        "endpoint": endpoint,
        "service_name": service_name,
        "create_spans": create_spans,
        "create_tables": create_tables,
        "validation": validation,
        "console": console,
        "export_interval_millis": export_interval_millis,
        "failure_log_dir": failure_log_dir,
        "failure_min_level": failure_min_level,
        "config": config,
        "signals": signals,
        "privacy": privacy,
        "capture_sql_text": capture_sql_text,
        "capture_paths": capture_paths,
        "capture_plan_fingerprint": capture_plan_fingerprint,
        "capture_plan_literal_fingerprint": capture_plan_literal_fingerprint,
        "sample_rate": sample_rate,
        "max_spans_per_session": max_spans_per_session,
        "max_attribute_bytes": max_attribute_bytes,
    }


def explain_config(
    spark_session,
    *,
    destination: str | None = None,
    endpoint: str | None = None,
    service_name: str | None = None,
    create_spans: bool | None = None,
    create_tables: bool = True,
    validation: str = "off",
    console: bool = False,
    config: OtelConfig | None = None,
    signals: Sequence[str] | str | None = None,
    failure_log_dir: str | None = None,
    failure_min_level: int | str | None = None,
    privacy: str | None = None,
    capture_sql_text: bool | None = None,
    capture_paths: bool | None = None,
    capture_plan_fingerprint: bool | None = None,
    capture_plan_literal_fingerprint: bool | None = None,
    sample_rate: float | None = None,
    max_spans_per_session: int | None = None,
    max_attribute_bytes: int | None = None,
) -> InstrumentationPlan:
    """Resolve instrumentation settings without patching Spark, creating tables, or probing OTLP."""
    options = _instrumentation_options(
        destination=destination,
        endpoint=endpoint,
        service_name=service_name,
        create_spans=create_spans,
        create_tables=create_tables,
        validation=validation,
        console=console,
        config=config,
        signals=signals,
        failure_log_dir=failure_log_dir,
        failure_min_level=failure_min_level,
        privacy=privacy,
        capture_sql_text=capture_sql_text,
        capture_paths=capture_paths,
        capture_plan_fingerprint=capture_plan_fingerprint,
        capture_plan_literal_fingerprint=capture_plan_literal_fingerprint,
        sample_rate=sample_rate,
        max_spans_per_session=max_spans_per_session,
        max_attribute_bytes=max_attribute_bytes,
    )
    *_, plan = _resolve_instrumentation_plan(
        spark_session,
        options=options,
        create_tables_for_resolution=False,
    )
    return plan


@dataclass(frozen=True)
class _InstrumentationStateChanges:
    session_changed: bool
    config_changed: bool
    create_spans_changed: bool
    signals_changed: bool
    console_changed: bool
    log_export_options_changed: bool
    export_interval_changed: bool
    budget_changed: bool

    @property
    def reset_runtime_handles(self) -> bool:
        return (
            self.session_changed
            or self.config_changed
            or self.create_spans_changed
            or self.signals_changed
            or self.console_changed
            or self.log_export_options_changed
            or self.export_interval_changed
        )

    @property
    def reconfigure_providers(self) -> bool:
        return (
            self.session_changed
            or self.config_changed
            or self.signals_changed
            or self.console_changed
            or self.log_export_options_changed
            or self.export_interval_changed
        )


def _instrumentation_state_changes_locked(
    spark_session,
    *,
    resolved_config: OtelConfig,
    resolved_create_spans: bool,
    provider_signals: tuple[str, ...],
    console_enabled: bool,
    log_export_options: dict[str, object],
    export_interval_millis: int | None,
    sample_rate: float,
    max_spans_per_session: int | None,
    max_attribute_bytes: int | None,
) -> _InstrumentationStateChanges:
    return _InstrumentationStateChanges(
        session_changed=id(spark_session) != _state.session_id,
        config_changed=resolved_config != _state.config,
        create_spans_changed=_state.create_spans != resolved_create_spans,
        signals_changed=provider_signals != _state.enabled_signals,
        console_changed=console_enabled != _state.console,
        log_export_options_changed=log_export_options != _state.log_export_options,
        export_interval_changed=export_interval_millis != _state.export_interval_millis,
        budget_changed=(
            sample_rate != _state.sample_rate
            or max_spans_per_session != _state.max_spans_per_session
            or max_attribute_bytes != _state.max_attribute_bytes
        ),
    )


def _publish_instrumentation_state_locked(
    *,
    resolved_create_spans: bool,
    plan_policy: PlanFingerprintPolicy,
    telemetry_policy: TelemetryPolicy,
    provider_signals: tuple[str, ...],
    console_enabled: bool,
    log_export_options: dict[str, object],
    export_interval_millis: int | None,
    sample_rate: float,
    max_spans_per_session: int | None,
    max_attribute_bytes: int | None,
    config: OtelConfig | None = None,
    reset_budget: bool = False,
    reset_runtime_handles: bool = False,
) -> None:
    _state.create_spans = resolved_create_spans
    if config is not None:
        _state.config = config
    _state.plan_fingerprint_policy = plan_policy
    _state.telemetry_policy = telemetry_policy
    _state.enabled_signals = provider_signals
    _state.console = console_enabled
    _state.log_export_options = log_export_options
    _state.export_interval_millis = export_interval_millis
    _state.sample_rate = sample_rate
    _state.max_spans_per_session = max_spans_per_session
    _state.max_attribute_bytes = max_attribute_bytes
    if reset_budget:
        _state.span_count = 0
    if reset_runtime_handles:
        _state.tracer = None
        _state.meter = None
        _state.operation_counter = None


def instrument(
    spark_session,
    *,
    destination: str | None = None,
    endpoint: str | None = None,
    service_name: str | None = None,
    create_spans: bool | None = None,
    create_tables: bool = True,
    validation: str = "off",
    console: bool = False,
    export_interval_millis: int | None = None,
    failure_log_dir: str | None = None,
    failure_min_level: int | str | None = None,
    config: OtelConfig | None = None,
    signals: Sequence[str] | str | None = None,
    privacy: str | None = None,
    capture_sql_text: bool | None = None,
    capture_paths: bool | None = None,
    capture_plan_fingerprint: bool | None = None,
    capture_plan_literal_fingerprint: bool | None = None,
    sample_rate: float | None = None,
    max_spans_per_session: int | None = None,
    max_attribute_bytes: int | None = None,
) -> OtelHandle | InstrumentationPlan:
    """Instrument a SparkSession for OTel tracing.

    Patches SparkSession.sql and DataFrame/DataFrameWriter actions to
    auto-propagate trace context to the JVM. On Spark Connect sessions
    (including Databricks Serverless), also installs a gRPC interceptor.

    Sets up trace, log, and metric export providers via the standalone
    export path (session-native auth, works on all runtimes).

    Args:
        spark_session: The active SparkSession.
        destination: UC destination shorthand (``catalog.schema``).
        signals: Optional subset of ``("traces", "metrics", "logs")`` to configure.
        create_spans: If None (default), create Python spans unless a JVM OTel
            listener/plugin already owns classic Spark instrumentation.
        create_tables: Auto-create UC tables if they don't exist (default True).
        validation: ``"off"``, ``"warn"``, or ``"raise"`` for live OTLP setup probes.
        console: Add stdout JSONL console exporters. With no OTLP destination, this is console-only.
        privacy: ``"safe"`` disables SQL text and paths; ``"full"`` enables them.
        sample_rate: Driver-side Spark action span sample rate, from 0.0 to 1.0.
        max_spans_per_session: Optional driver-side Spark action span cap.
        max_attribute_bytes: Optional byte limit for string span attributes.
        config: Explicit :class:`~pyspark_otel.config.OtelConfig` (overrides kwargs).

    Returns:
        :class:`~pyspark_otel.config.OtelHandle`.
    """
    options = _instrumentation_options(
        destination=destination,
        endpoint=endpoint,
        service_name=service_name,
        create_spans=create_spans,
        create_tables=create_tables,
        validation=validation,
        console=console,
        export_interval_millis=export_interval_millis,
        failure_log_dir=failure_log_dir,
        failure_min_level=failure_min_level,
        config=config,
        signals=signals,
        privacy=privacy,
        capture_sql_text=capture_sql_text,
        capture_paths=capture_paths,
        capture_plan_fingerprint=capture_plan_fingerprint,
        capture_plan_literal_fingerprint=capture_plan_literal_fingerprint,
        sample_rate=sample_rate,
        max_spans_per_session=max_spans_per_session,
        max_attribute_bytes=max_attribute_bytes,
    )

    (
        resolved_config,
        sdk_config,
        is_connect,
        _backend_otel,
        resolved_create_spans,
        provider_signals,
        telemetry_policy,
        _privacy_mode,
        plan_policy,
        sample_rate,
        max_spans_per_session,
        max_attribute_bytes,
        validation_probe,
        validation_raise,
        plan,
    ) = _resolve_instrumentation_plan(
        spark_session,
        options=options,
        create_tables_for_resolution=bool(create_tables),
    )

    log_export_options = _log_export_options_from_values(options)
    console_enabled = bool(plan.console)
    handle: OtelHandle | None = None

    with _state.lock:
        if _state.instrumented:
            # Re-instrumentation: update state and reconfigure if needed.
            state_snapshot = _state_snapshot_locked()
            previous_create_spans = _state.create_spans
            changes = _instrumentation_state_changes_locked(
                spark_session,
                resolved_config=resolved_config,
                resolved_create_spans=resolved_create_spans,
                provider_signals=provider_signals,
                console_enabled=console_enabled,
                log_export_options=log_export_options,
                export_interval_millis=export_interval_millis,
                sample_rate=sample_rate,
                max_spans_per_session=max_spans_per_session,
                max_attribute_bytes=max_attribute_bytes,
            )

            try:
                _publish_instrumentation_state_locked(
                    resolved_create_spans=resolved_create_spans,
                    plan_policy=plan_policy,
                    telemetry_policy=telemetry_policy,
                    provider_signals=provider_signals,
                    console_enabled=console_enabled,
                    log_export_options=log_export_options,
                    export_interval_millis=export_interval_millis,
                    sample_rate=sample_rate,
                    max_spans_per_session=max_spans_per_session,
                    max_attribute_bytes=max_attribute_bytes,
                    reset_budget=changes.budget_changed,
                    reset_runtime_handles=changes.reset_runtime_handles,
                )

                if changes.session_changed:
                    _patch_spark_session(type(spark_session))

                _patch_delta_lake_actions(create_spans=resolved_create_spans)

                if changes.reconfigure_providers:
                    _state.session_id = id(spark_session)
                    _state.config = resolved_config
                    _configure_providers_for_instrumentation(
                        spark_session,
                        sdk_config,
                        signals=provider_signals,
                        export_interval_millis=export_interval_millis,
                        log_export_options=log_export_options,
                        raise_on_error=validation_raise,
                        console=console_enabled,
                    )
                    if is_connect:
                        _call_optional(
                            "pyspark_otel.connect",
                            "reinstall_interceptor",
                            spark_session,
                            log_debug="Could not reinstall Connect interceptor: %s",
                        )
            except Exception:
                snapshot_config = state_snapshot.get("config")
                restored_providers = False
                if snapshot_config is not None:
                    try:
                        _configure_providers_for_instrumentation(
                            spark_session,
                            snapshot_config,
                            signals=state_snapshot.get("enabled_signals") or (),
                            export_interval_millis=state_snapshot.get("export_interval_millis"),
                            log_export_options=dict(state_snapshot.get("log_export_options") or {}),
                            raise_on_error=False,
                            console=bool(state_snapshot.get("console")),
                        )
                        restored_providers = True
                    except Exception as restore_exc:
                        _logger.warning(
                            "Could not restore previous export providers after failed reinstrumentation: %s",
                            restore_exc,
                        )
                _restore_state_snapshot_locked(state_snapshot)
                if restored_providers:
                    _state.tracer = None
                    _state.meter = None
                    _state.operation_counter = None
                _patch_delta_lake_actions(create_spans=previous_create_spans)
                raise

            handle = OtelHandle(
                spark_session,
                resolved_config,
                name="instrument",
                close_callback=lambda: uninstrument(spark_session),
            )
        else:
            # First-time instrumentation
            # Configure log level from Spark conf or environment
            try:
                _call_optional(
                    "pyspark_otel.logging_config",
                    "configure_logging",
                    _conf_get(spark_session, "spark.otel.python.log.level", "") or None,
                )

                _publish_instrumentation_state_locked(
                    resolved_create_spans=resolved_create_spans,
                    config=resolved_config,
                    plan_policy=plan_policy,
                    telemetry_policy=telemetry_policy,
                    provider_signals=provider_signals,
                    console_enabled=console_enabled,
                    log_export_options=log_export_options,
                    export_interval_millis=export_interval_millis,
                    sample_rate=sample_rate,
                    max_spans_per_session=max_spans_per_session,
                    max_attribute_bytes=max_attribute_bytes,
                )
                _patch_spark_session(type(spark_session))
                _patch_dataframe_actions()
                _patch_delta_lake_actions(create_spans=resolved_create_spans)

                # Set up providers (traces, logs, metrics) via standalone export path
                _configure_providers_for_instrumentation(
                    spark_session,
                    sdk_config,
                    signals=provider_signals,
                    export_interval_millis=export_interval_millis,
                    log_export_options=log_export_options,
                    raise_on_error=validation_raise,
                    console=console_enabled,
                )

                # Install gRPC interceptor for Connect sessions
                if is_connect:
                    _call_optional(
                        "pyspark_otel.connect",
                        "instrument_connect",
                        spark_session,
                        log_debug="Could not install Connect interceptor: %s",
                    )

                _state.instrumented = True
                _state.session_id = id(spark_session)
            except Exception:
                _rollback_instrumentation_locked(spark_session)
                raise

    if handle is None:
        handle = OtelHandle(
            spark_session,
            resolved_config,
            name="instrument",
            close_callback=lambda: uninstrument(spark_session),
        )
    return _validate_or_rollback(
        handle,
        spark_session,
        validation_probe=validation_probe,
        raise_on_error=validation_raise,
    )


def uninstrument(spark_session=None) -> None:
    """Restore original methods, remove gRPC interceptor, and tear down providers."""
    with _state.lock:
        _unpatch_delta_lake_actions()
        _state.reset()
        reset_instrumentation_hooks()
    if spark_session is not None:
        _call_optional("pyspark_otel.connect", "uninstrument_connect", spark_session)
    else:
        _call_optional("pyspark_otel.connect", "_reset")
    _teardown_providers()


# --- internals ---


def _is_connect_session(spark_session) -> bool:
    """Check if this is a Spark Connect session (has a gRPC client)."""
    try:
        client = spark_session.client
        return hasattr(client, "_channel")
    except Exception:
        return False


def _get_session(obj):
    """Resolve the active SparkSession from a DataFrame, DataFrameWriter, or SparkSession."""
    # DataFrame has .sparkSession
    session = getattr(obj, "sparkSession", None)
    if session is not None:
        return session
    # DataFrameWriter wraps a DataFrame via ._df
    df = getattr(obj, "_df", None)
    if df is not None:
        return getattr(df, "sparkSession", None)
    # obj is the SparkSession itself
    return obj


def _should_create_budgeted_span() -> bool:
    with _state.lock:
        sample_rate = float(_state.sample_rate)
        if sample_rate <= 0.0:
            return False
        if sample_rate < 1.0 and random.random() >= sample_rate:
            return False
        max_spans = _state.max_spans_per_session
        if max_spans is not None and _state.span_count >= max_spans:
            return False
        _state.span_count += 1
    return True


def _bounded_span_attrs(attrs):
    max_bytes = _state.max_attribute_bytes
    if max_bytes is None or attrs is None:
        return attrs
    bounded = {}
    for key, value in attrs.items():
        if isinstance(value, str):
            value = _truncate_utf8_by_codepoint(value, max_bytes)
        bounded[key] = value
    return bounded


def _truncate_utf8_by_codepoint(value: str, max_bytes: int) -> str:
    encoded = value.encode("utf-8")
    if len(encoded) <= max_bytes:
        return value
    used = 0
    chars = []
    for char in value:
        char_len = len(char.encode("utf-8"))
        if used + char_len > max_bytes:
            break
        chars.append(char)
        used += char_len
    return "".join(chars)


def _call_with_context(
    session,
    fn,
    span_name=None,
    span_attrs=None,
    span_kind=None,
    result_hook=None,
    metric_operation=None,
):
    """Execute fn with trace-context tag injection, optionally inside a span."""
    try:
        result = call_with_instrumentation_context(
            session,
            fn,
            create_span=bool(_state.create_spans),
            tracer_getter=_get_tracer,
            instrumentation="pyspark_otel.auto",
            span_name=span_name,
            span_attrs=_bounded_span_attrs(span_attrs),
            span_kind=span_kind,
            result_hook=result_hook,
            span_budgeter=_should_create_budgeted_span,
        )
    except Exception:
        _record_operation(metric_operation, status="error")
        raise
    _record_operation(metric_operation, status="ok")
    return result


def _wrap_instance_action(original, action_name):
    """Wrap a DataFrame/DataFrameWriter action. Resolves session from self."""
    @functools.wraps(original)
    def wrapper(self, *args, **kwargs):
        session = _get_session(self)
        return _call_with_context(
            session,
            lambda: original(self, *args, **kwargs),
            span_name=f"spark.{action_name}",
            span_attrs=_plan_attrs(self, session),
            span_kind=SpanKind.CLIENT,
            metric_operation=action_name,
        )
    return wrapper


def _plan_attrs(dataframe, session, hook_context=None):
    attrs = sanitize_telemetry_attributes(
        plan_fingerprint_attributes_from_dataframe(
            dataframe,
            spark_session=session,
            policy=_state.plan_fingerprint_policy,
        ),
        policy=_state.telemetry_policy,
    )
    attrs = _bounded_span_attrs(attrs)
    return apply_attribute_filter(attrs, hook_context) if hook_context is not None else attrs


def _patch_spark_session(session_cls):
    """Patch SparkSession.sql to propagate context."""
    def _factory(original_sql):
        @functools.wraps(original_sql)
        def patched_sql(self, query, *args, **kwargs):
            hook_context_attrs = sanitize_telemetry_attributes(
                {"db.query.text": query},
                policy=_state.telemetry_policy,
            )

            def _set_result_plan_attrs(result, span, hook_context):
                if span is None:
                    return
                for key, value in _plan_attrs(result, self, hook_context).items():
                    try:
                        span.set_attribute(key, value)
                    except Exception:
                        pass

            return _call_with_context(
                self,
                lambda: original_sql(self, query, *args, **kwargs),
                span_name="spark.sql",
                span_attrs=hook_context_attrs,
                span_kind=SpanKind.CLIENT,
                result_hook=_set_result_plan_attrs,
                metric_operation="sql",
            )

        return patched_sql

    patch_method(
        session_cls,
        "sql",
        _factory,
        marker="_pyspark_otel_patched",
        originals=_state.originals,
    )


def _patch_class_actions(target_cls, action_names: Sequence[str], *, action_prefix: str = "") -> None:
    """Patch action methods on a PySpark class exactly once."""
    for name in action_names:
        action_name = f"{action_prefix}{name}" if action_prefix else name
        patch_method(
            target_cls,
            name,
            lambda original, action_name=action_name: _wrap_instance_action(original, action_name),
            marker="_pyspark_otel_patched",
            originals=_state.originals,
        )


def _patch_dataframe_actions():
    """Patch DataFrame and DataFrameWriter action methods."""
    for dataframe_cls in _candidate_pyspark_classes(
        ("pyspark.sql", "DataFrame"),
        ("pyspark.sql.classic.dataframe", "DataFrame"),
        ("pyspark.sql.connect.dataframe", "DataFrame"),
    ):
        _patch_class_actions(dataframe_cls, _DATAFRAME_ACTIONS)

    for writer_cls in _candidate_pyspark_classes(
        ("pyspark.sql", "DataFrameWriter"),
        ("pyspark.sql.readwriter", "DataFrameWriter"),
        ("pyspark.sql.connect.readwriter", "DataFrameWriter"),
    ):
        _patch_class_actions(writer_cls, _DATAFRAME_WRITER_ACTIONS, action_prefix="write.")

    for writer_v2_cls in _candidate_pyspark_classes(
        ("pyspark.sql", "DataFrameWriterV2"),
        ("pyspark.sql.readwriter", "DataFrameWriterV2"),
        ("pyspark.sql.connect.readwriter", "DataFrameWriterV2"),
    ):
        _patch_class_actions(writer_v2_cls, _DATAFRAME_WRITER_V2_ACTIONS, action_prefix="write.")


def _candidate_pyspark_classes(*targets: tuple[str, str]) -> list[type]:
    classes: list[type] = []
    seen: set[type] = set()
    for module_name, class_name in targets:
        try:
            cls = getattr(importlib.import_module(module_name), class_name, None)
        except ImportError:
            continue
        if isinstance(cls, type) and cls not in seen:
            seen.add(cls)
            classes.append(cls)
    return classes


def _patch_delta_lake_actions(*, create_spans: bool) -> None:
    """Patch Delta Lake Python APIs when delta-spark is installed."""
    try:
        from pyspark_otel.delta import instrument_delta

        instrument_delta(create_spans=create_spans)
    except Exception as e:
        _logger.debug("Could not install Delta Lake instrumentation: %s", e)


def _unpatch_delta_lake_actions() -> None:
    try:
        from pyspark_otel.delta import uninstrument_delta

        uninstrument_delta()
    except Exception:
        pass
