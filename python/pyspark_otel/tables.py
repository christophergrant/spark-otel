"""Databricks UC table DDL for v2 OTLP signal tables."""

from __future__ import annotations

import logging
import re

logger = logging.getLogger("pyspark.otel.tables")

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_-]+$")

# ---------------------------------------------------------------------------
# v2 schemas (VARIANT attributes, liquid clustering, row tracking)
# ---------------------------------------------------------------------------

_RESOURCE_STRUCT = """\
  resource STRUCT<
    attributes: VARIANT,
    dropped_attributes_count: INT
  >,
  resource_schema_url STRING"""

_INSTRUMENTATION_SCOPE_STRUCT = """\
  instrumentation_scope STRUCT<
    name: STRING,
    version: STRING,
    attributes: VARIANT,
    dropped_attributes_count: INT
  >"""

_DELTA_TABLE_PROPERTIES = """\
TBLPROPERTIES (
  'otel.schemaVersion' = 'v2',
  'delta.enableVariantShredding' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.domainMetadata' = 'supported',
  'delta.feature.rowTracking' = 'supported'
)"""

_METRIC_EXEMPLARS_FIELD = """\
    exemplars: ARRAY<STRUCT<
      time_unix_nano: LONG,
      value: DOUBLE,
      span_id: STRING,
      trace_id: STRING,
      filtered_attributes: VARIANT
    >>"""

_LOGS_V2 = f"""\
CREATE TABLE IF NOT EXISTS {{fq_table}} (
  record_id STRING,
  time TIMESTAMP,
  date DATE,
  service_name STRING,
  event_name STRING,
  trace_id STRING,
  span_id STRING,
  time_unix_nano LONG,
  observed_time_unix_nano LONG,
  severity_number STRING,
  severity_text STRING,
  body VARIANT,
  attributes VARIANT,
  dropped_attributes_count INT,
  flags INT,
{_RESOURCE_STRUCT},
{_INSTRUMENTATION_SCOPE_STRUCT},
  log_schema_url STRING
) USING DELTA
CLUSTER BY (time, service_name)
{_DELTA_TABLE_PROPERTIES}\
"""

_SPANS_V2 = f"""\
CREATE TABLE IF NOT EXISTS {{fq_table}} (
  record_id STRING,
  time TIMESTAMP,
  date DATE,
  service_name STRING,
  trace_id STRING,
  span_id STRING,
  trace_state STRING,
  parent_span_id STRING,
  flags INT,
  name STRING,
  kind STRING,
  start_time_unix_nano LONG,
  end_time_unix_nano LONG,
  attributes VARIANT,
  dropped_attributes_count INT,
  events ARRAY<STRUCT<
    time_unix_nano: LONG,
    name: STRING,
    attributes: VARIANT,
    dropped_attributes_count: INT
  >>,
  dropped_events_count INT,
  links ARRAY<STRUCT<
    trace_id: STRING,
    span_id: STRING,
    trace_state: STRING,
    attributes: VARIANT,
    dropped_attributes_count: INT,
    flags: INT
  >>,
  dropped_links_count INT,
  status STRUCT<
    message: STRING,
    code: STRING
  >,
{_RESOURCE_STRUCT},
{_INSTRUMENTATION_SCOPE_STRUCT},
  span_schema_url STRING
) USING DELTA
CLUSTER BY (time, service_name, trace_id)
{_DELTA_TABLE_PROPERTIES}\
"""

_METRICS_V2 = f"""\
CREATE TABLE IF NOT EXISTS {{fq_table}} (
  record_id STRING,
  time TIMESTAMP,
  date DATE,
  service_name STRING,
  name STRING,
  description STRING,
  start_time_unix_nano LONG,
  time_unix_nano LONG,
  unit STRING,
  metric_type STRING,
  gauge STRUCT<
    value: DOUBLE,
{_METRIC_EXEMPLARS_FIELD},
    attributes: VARIANT,
    flags: INT
  >,
  sum STRUCT<
    value: DOUBLE,
{_METRIC_EXEMPLARS_FIELD},
    attributes: VARIANT,
    flags: INT,
    aggregation_temporality: STRING,
    is_monotonic: BOOLEAN
  >,
  histogram STRUCT<
    count: LONG,
    sum: DOUBLE,
    bucket_counts: ARRAY<LONG>,
    explicit_bounds: ARRAY<DOUBLE>,
{_METRIC_EXEMPLARS_FIELD},
    attributes: VARIANT,
    flags: INT,
    min: DOUBLE,
    max: DOUBLE,
    aggregation_temporality: STRING
  >,
  exponential_histogram STRUCT<
    attributes: VARIANT,
    count: LONG,
    sum: DOUBLE,
    scale: INT,
    zero_count: LONG,
    positive_bucket: STRUCT<
      offset: INT,
      bucket_counts: ARRAY<LONG>
    >,
    negative_bucket: STRUCT<
      offset: INT,
      bucket_counts: ARRAY<LONG>
    >,
    flags: INT,
{_METRIC_EXEMPLARS_FIELD},
    min: DOUBLE,
    max: DOUBLE,
    zero_threshold: DOUBLE,
    aggregation_temporality: STRING
  >,
  summary STRUCT<
    count: LONG,
    sum: DOUBLE,
    quantile_values: ARRAY<STRUCT<
      quantile: DOUBLE,
      value: DOUBLE
    >>,
    attributes: VARIANT,
    flags: INT
  >,
  metadata VARIANT,
{_RESOURCE_STRUCT},
{_INSTRUMENTATION_SCOPE_STRUCT},
  metric_schema_url STRING
) USING DELTA
CLUSTER BY (time, service_name)
{_DELTA_TABLE_PROPERTIES}\
"""

# ---------------------------------------------------------------------------
# DDL lookup
# ---------------------------------------------------------------------------

_SUPPORTED_SCHEMA_VERSION = "v2"
_DDL_BY_SIGNAL = {
    "logs": _LOGS_V2,
    "traces": _SPANS_V2,
    "spans": _SPANS_V2,
    "metrics": _METRICS_V2,
}


def _quote_uc_identifier(value: str, kind: str) -> str:
    clean = str(value or "").strip()
    if not clean:
        raise ValueError(f"{kind} is required")
    if not _IDENTIFIER_RE.fullmatch(clean):
        raise ValueError(
            f"Unsupported UC {kind} {value!r}. Only letters, numbers, '_' and '-' are supported.",
        )
    return f"`{clean}`"


def _uc_table_name(catalog: str, schema: str, table: str) -> tuple[str, str]:
    unquoted = ".".join(
        str(part or "").strip()
        for part in (catalog, schema, table)
    )
    quoted = ".".join(
        (
            _quote_uc_identifier(catalog, "catalog"),
            _quote_uc_identifier(schema, "schema"),
            _quote_uc_identifier(table, "table"),
        ),
    )
    return unquoted, quoted


def ensure_table(
    spark_session,
    catalog: str,
    schema: str,
    table: str,
    signal: str,
    *,
    schema_version: str = "v2",
) -> str:
    """Create an OTLP UC table if it doesn't exist.

    Args:
        spark_session: Active SparkSession.
        catalog: UC catalog name.
        schema: UC schema name.
        table: Table name (e.g. ``"logs"``, ``"spans"``, ``"metrics"``).
        signal: Signal type — ``"logs"``, ``"traces"``/``"spans"``, or ``"metrics"``.
        schema_version: OTLP schema version. Only ``"v2"`` is supported.

    Returns:
        The fully-qualified table name.

    Raises:
        ValueError: If the signal type is unknown or a non-v2 schema is requested.
    """
    if schema_version != _SUPPORTED_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported schema version: {schema_version!r}. "
            f"Only {_SUPPORTED_SCHEMA_VERSION!r} is supported.",
        )
    if signal not in _DDL_BY_SIGNAL:
        raise ValueError(f"Unknown signal type: {signal!r}. Expected one of: {sorted(_DDL_BY_SIGNAL)}")
    if spark_session is None:
        raise ValueError("spark_session is required to create tables")

    fq_table, quoted_table = _uc_table_name(catalog, schema, table)
    ddl = _DDL_BY_SIGNAL[signal].format(fq_table=quoted_table)
    try:
        spark_session.sql(ddl)
        logger.info("Ensured %s table exists: %s (schemaVersion=%s)", signal, fq_table, _SUPPORTED_SCHEMA_VERSION)
    except Exception as e:
        logger.warning("Could not create %s table %s: %s", signal, fq_table, e)
        raise
    return fq_table


def ensure_otel_tables(
    spark_session,
    catalog: str,
    schema: str,
    *,
    logs_table: str = "otel_logs",
    traces_table: str = "otel_spans",
    metrics_table: str = "otel_metrics",
    schema_version: str = "v2",
) -> dict[str, str]:
    """Create all three OTLP UC tables if they don't exist.

    Args:
        spark_session: Active SparkSession.
        catalog: UC catalog name.
        schema: UC schema name.
        logs_table: Logs table name (default ``"otel_logs"``).
        traces_table: Traces table name (default ``"otel_spans"``).
        metrics_table: Metrics table name (default ``"otel_metrics"``).
        schema_version: OTLP schema version. Only ``"v2"`` is supported.

    Returns:
        Dict mapping signal name to fully-qualified table name.
    """
    return {
        "logs": ensure_table(spark_session, catalog, schema, logs_table, "logs", schema_version=schema_version),
        "traces": ensure_table(
            spark_session, catalog, schema, traces_table, "traces", schema_version=schema_version,
        ),
        "metrics": ensure_table(
            spark_session, catalog, schema, metrics_table, "metrics", schema_version=schema_version,
        ),
    }
