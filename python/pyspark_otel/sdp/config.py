"""SDP runtime context and configuration resolution."""

from __future__ import annotations

import logging
import os
from collections.abc import Sequence
from typing import Any

from pyspark_otel._export_auth import (
    AuthHeaderProvider,
    acquire_oauth_token,
    detect_runtime_bearer_token,
    detect_runtime_workspace_host,
    sdk_auth_headers,
)
from pyspark_otel.config import (
    DatabricksTables,
    OtelAuthConfig,
    OtelConfig,
    ResolvedAuthSettings,
    ResolvedRuntimeConfig,
    clean_mapping,
    coalesce_str,
    ensure_auth_config,
    ensure_tables_config,
)
from pyspark_otel.config import conf_get as _conf_get
from pyspark_otel.runtime_config import (
    resolve_runtime_auth_settings,
    resolve_runtime_extra_exporters,
    resolve_runtime_otlp_headers,
    resolve_runtime_tables,
    resolve_runtime_target,
    resolve_runtime_transport_settings,
)

logger = logging.getLogger("pyspark.otel.sdp")

# ---------------------------------------------------------------------------
# Runtime context extraction
# ---------------------------------------------------------------------------

def _collect_runtime_context() -> dict[str, Any]:
    """Collect pipeline context available at instrument_sdp() time.

    Tries three sources in order:
    1. spark.conf — pipeline identity and cloud metadata (Tier 1 + 2)
    2. sdp.pipeline module globals — notebook path, publishing mode (Tier 2)
    3. JVM bridge (Py4J only) — update_id, pipeline name, execution mode
    """
    ctx: dict[str, Any] = {}

    # --- Tier 1+2: spark.conf ---
    spark = _get_spark_session()
    if spark is not None:
        _CONF_KEYS = {
            "pipelines.id": "sdp.pipeline.id",
            "pipelines.catalog": "sdp.catalog",
            "pipelines.schema": "sdp.schema",
            "pipelines.cloud": "cloud.provider",
            "pipelines.dbrVersion": "databricks.runtime.version",
            "pipelines.channel": "sdp.channel",
            "pipelines.pipelineType": "sdp.pipeline.type",
            "pipelines.target": "sdp.target",
        }
        for conf_key, attr_key in _CONF_KEYS.items():
            try:
                val = spark.conf.get(conf_key)
                if val:
                    ctx[attr_key] = val
            except Exception:
                pass

    # --- Tier 2: sdp.pipeline module globals ---
    try:
        import sdp.pipeline as _pipeline_mod
        if hasattr(_pipeline_mod, "path") and _pipeline_mod.path:
            ctx["code.filepath"] = _pipeline_mod.path
        if hasattr(_pipeline_mod, "publishing_mode"):
            pm = _pipeline_mod.publishing_mode
            if pm is not None:
                ctx["sdp.publishing.mode"] = str(pm.name) if hasattr(pm, "name") else str(pm)
    except Exception:
        pass

    # --- JVM bridge: update_id, pipeline name, execution mode ---
    if spark is not None:
        _extract_jvm_context(spark, ctx)

    return ctx


def _extract_jvm_context(spark, ctx: dict[str, Any]):
    """Try to reach Scala Pipeline internals via Py4J JVM bridge.

    This only works in classic (non-Connect) mode. Each field is extracted
    independently so a failure in one doesn't block the others.
    """
    try:
        jvm = spark._jvm
        if jvm is None:
            return
    except Exception:
        return

    # Path 1: sdp.py4j_helpers.get_current_scala_pipeline()
    pipeline_obj = None
    try:
        from sdp.py4j_helpers import get_current_scala_pipeline
        pipeline_obj = get_current_scala_pipeline()
    except Exception:
        pass

    # Path 2: Pipeline.getActiveContextPipeline() via JVM
    if pipeline_obj is None:
        try:
            pipeline_obj = (
                jvm.com.databricks.pipelines.Pipeline
                .getActiveContextPipeline()
            )
        except Exception:
            pass

    if pipeline_obj is None:
        return

    # Pipeline name
    if "sdp.pipeline.name" not in ctx:
        try:
            name = pipeline_obj.getName()
            if name:
                ctx["sdp.pipeline.name"] = name
        except Exception:
            pass
        try:
            name = pipeline_obj.name()
            if name and "sdp.pipeline.name" not in ctx:
                ctx["sdp.pipeline.name"] = name
        except Exception:
            pass

    # Update context → update_id, execution mode
    update_ctx = None
    for getter in ("getUpdateContext", "updateContext", "currentUpdateContext"):
        try:
            update_ctx = getattr(pipeline_obj, getter)()
            if update_ctx is not None:
                break
        except Exception:
            continue

    if update_ctx is not None:
        # Update ID
        for getter in ("getUpdateId", "updateId"):
            try:
                uid = getattr(update_ctx, getter)()
                # Scala Option → unwrap if needed
                if hasattr(uid, "get"):
                    uid = uid.get()
                if uid:
                    ctx["sdp.update.id"] = str(uid)
                    break
            except Exception:
                continue

        # Execution mode (CONTINUOUS / TRIGGERED)
        for getter in ("getExecutionMode", "executionMode"):
            try:
                mode = getattr(update_ctx, getter)()
                if hasattr(mode, "name"):
                    mode = mode.name()
                if hasattr(mode, "toString"):
                    mode = mode.toString()
                if mode:
                    ctx["sdp.execution.mode"] = str(mode)
                    break
            except Exception:
                continue


def _get_spark_session():
    """Get the active SparkSession, trying SDP helper first."""
    try:
        from sdp.pipeline import get_current_spark_session
        return get_current_spark_session()
    except Exception:
        pass
    try:
        from pyspark.sql import SparkSession
        return SparkSession.getActiveSession()
    except Exception:
        return None


# ---------------------------------------------------------------------------
# OTel SDK configuration
# ---------------------------------------------------------------------------

def _detect_workspace_host_from_context(profile: str = "") -> str:
    """Detect workspace host on serverless/SDP via Spark-local and shared runtime helpers."""
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession()
        if spark is not None:
            url = spark.sparkContext._jsc.sc().getLocalProperty("spark.databricks.api.url")  # type: ignore[union-attr]
            if url:
                return url
    except Exception:
        spark = None
    return detect_runtime_workspace_host(spark, profile=profile, conf_getter=_conf_get)


def _resolve_sdp_auth(
    spark,
    endpoint: str,
    explicit_auth: OtelAuthConfig,
    profile: str = "",
    transport=None,
) -> dict[str, Any]:
    auth_settings = resolve_runtime_auth_settings(
        explicit_auth,
        spark_session=spark,
        conf_getter=_conf_get,
    )

    notebook_token_logged = False

    def _notebook_token() -> str:
        nonlocal notebook_token_logged
        token = detect_runtime_bearer_token(spark, profile=profile, conf_getter=_conf_get)
        if token and not notebook_token_logged:
            logger.info("Injecting auto-detected notebook token (no auth header set)")
            notebook_token_logged = True
        return token

    notebook_token_getter = _notebook_token if auth_settings.mode in {"", "auto", "native"} else None
    provider = AuthHeaderProvider(
        spark,
        endpoint,
        mode=auth_settings.mode,
        client_id=auth_settings.client_id,
        client_secret=auth_settings.client_secret,
        static_token=auth_settings.token,
        token_url=auth_settings.token_url,
        scopes=auth_settings.scopes,
        basic_username=auth_settings.basic_username,
        basic_password=auth_settings.basic_password,
        static_headers=auth_settings.headers,
        databricks_profile=profile,
        conf_getter=_conf_get,
        oauth_token_fetcher=acquire_oauth_token,
        native_headers_getter=sdk_auth_headers,
        final_bearer_token_getter=notebook_token_getter,
        missing_auth_warning=None,
        transport=transport,
    )
    headers: dict[str, str] = provider.headers()
    if not headers or not any(key.lower() == "authorization" for key in headers):
        if auth_settings.mode not in {"none", "custom"}:
            logger.warning(
                "No OTLP auth resolved. Set spark.otel.auth.client.id + "
                "spark.otel.auth.client.secret, or ensure Databricks SDK "
                "is configured, or pass auth_headers explicitly."
            )

    return {
        "mode": auth_settings.mode,
        "headers": headers,
        "auth_provider": provider,
        "client_id": auth_settings.client_id,
        "client_secret": auth_settings.client_secret,
        "token": auth_settings.token,
        "token_url": auth_settings.token_url,
        "scopes": auth_settings.scopes,
        "basic_username": auth_settings.basic_username,
        "basic_password": auth_settings.basic_password,
    }


def _resolve_sdp_config(
    endpoint: str,
    service_name: str,
    traces_table: str,
    metrics_table: str,
    logs_table: str,
    auth_headers: dict[str, str] | None,
    extra_exporters: list[dict[str, Any]] | None = None,
    config: OtelConfig | None = None,
    signals: Sequence[str] | str | None = None,
    raise_on_error: bool = False,
) -> ResolvedRuntimeConfig:
    if config is not None and not isinstance(config, OtelConfig):
        raise TypeError("config must be an OtelConfig instance")
    _reject_mixed_sdp_config_kwargs(
        config=config,
        endpoint=endpoint,
        service_name=service_name,
        traces_table=traces_table,
        metrics_table=metrics_table,
        logs_table=logs_table,
        auth_headers=auth_headers,
        extra_exporters=extra_exporters,
    )

    explicit = config or OtelConfig()
    explicit_auth = ensure_auth_config(explicit.auth)
    explicit_tables = ensure_tables_config(explicit.tables)

    spark = _get_spark_session()
    target = resolve_runtime_target(
        spark_session=spark,
        conf_getter=_conf_get,
        explicit_endpoint=explicit.endpoint or endpoint,
        explicit_profile=explicit.profile,
        explicit_protocol=explicit.protocol,
        explicit_service_name=explicit.service_name,
        service_name_override=service_name,
        default_service_name="sdp-pipeline",
        workspace_host_resolver=lambda profile: coalesce_str(
            _conf_get(spark, "spark.databricks.workspaceUrl"),
            _conf_get(spark, "spark.databricks.workspace.url"),
            os.getenv("DATABRICKS_HOST"),
            _detect_workspace_host_from_context(profile=profile),
        ),
        workspace_host_after_profile=True,
    )
    resolved_profile = target.profile
    resolved_endpoint = target.endpoint
    resolved_hostname = target.hostname
    resolved_service_name = target.service_name
    resolved_protocol = target.protocol
    if not explicit.endpoint and resolved_endpoint and target.workspace_host:
        logger.info("OTLP endpoint auto-detected from workspace: %s", resolved_endpoint)

    resolved_tables = resolve_runtime_tables(
        explicit_tables,
        spark_session=spark,
        conf_getter=_conf_get,
        traces_override=traces_table,
        logs_override=logs_table,
        metrics_override=metrics_table,
        signals=signals,
    )

    try:
        resolved_tables.validate(require_all=False)
    except ValueError as exc:
        if raise_on_error:
            raise
        logger.warning("Table validation issue: %s", exc)
        # Don't clear tables entirely — keep any that ARE valid 3-part names
        _valid = {}
        for sig in ("traces", "logs", "metrics"):
            tbl = getattr(resolved_tables, sig, "")
            if tbl and tbl.count(".") == 2:
                _valid[sig] = tbl
            else:
                logger.warning("Dropping invalid %s table: %r", sig, tbl)
        resolved_tables = DatabricksTables(**_valid)

    headers = resolve_runtime_otlp_headers(
        spark_session=spark,
        conf_getter=_conf_get,
    )
    resolved_transport = resolve_runtime_transport_settings(
        explicit.transport,
        spark_session=spark,
        conf_getter=_conf_get,
    )
    resolved_auth = _resolve_sdp_auth(
        spark,
        resolved_endpoint,
        explicit_auth,
        profile=resolved_profile,
        transport=resolved_transport,
    )
    resolved_extra_exporters = resolve_runtime_extra_exporters(
        [
            *explicit.extra_exporters,
            *(extra_exporters or ()),
        ],
        spark_session=spark,
        conf_getter=_conf_get,
    )
    headers.update(resolved_auth["headers"])
    headers.update(clean_mapping(auth_headers))
    headers.update(clean_mapping(explicit.headers))

    return ResolvedRuntimeConfig(
        endpoint=resolved_endpoint,
        hostname=resolved_hostname,
        profile=resolved_profile,
        protocol=resolved_protocol,
        service_name=resolved_service_name,
        tables=resolved_tables,
        headers=headers,
        auth=ResolvedAuthSettings(
            mode=resolved_auth["mode"],
            client_id=resolved_auth["client_id"],
            client_secret=resolved_auth["client_secret"],
            token=resolved_auth["token"],
            token_url=resolved_auth["token_url"],
            scopes=resolved_auth["scopes"],
            basic_username=resolved_auth["basic_username"],
            basic_password=resolved_auth["basic_password"],
            headers=resolved_auth["headers"],
        ),
        auth_provider=resolved_auth["auth_provider"],
        transport=resolved_transport,
        extra_exporters=resolved_extra_exporters,
    )


def _reject_mixed_sdp_config_kwargs(
    *,
    config: OtelConfig | None,
    endpoint: str,
    service_name: str,
    traces_table: str,
    metrics_table: str,
    logs_table: str,
    auth_headers: dict[str, str] | None,
    extra_exporters,
) -> None:
    if config is None:
        return
    del endpoint, service_name
    if not any((traces_table, metrics_table, logs_table, auth_headers, extra_exporters)):
        return
    raise ValueError(
        "config= cannot be combined with table/auth/extra-exporter keyword arguments; "
        "put those values on OtelConfig."
    )


def _resolved_sdp_otel_config(
    resolved: ResolvedRuntimeConfig,
    base_config: OtelConfig | None = None,
) -> OtelConfig:
    """Materialize the applied SDP config for validation and handles."""
    return resolved.to_otel_config(base_config)
