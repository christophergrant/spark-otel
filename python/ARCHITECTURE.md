# Python Architecture

## How it works

Three instrumentation paths, one per compute model:

```
    Auto-instrumentation (classic + Connect)
    =========================================

    instrument(spark)
         │
         ├── Patches SparkSession.sql()
         ├── Patches 30+ DataFrame/DataFrameWriter actions
         │     (collect, count, save, saveAsTable, ...)
         │
         ├── On every call:
         │     1. Create span (if create_spans=True)
         │     2. Inject traceparent via spark.addTag()
         │     3. Call original method
         │     4. Remove tag in finally block
         │
         └── If Spark Connect session detected:
               │
               v
         ┌────────────────────────────────┐
         │  ConnectInterceptor            │  gRPC ClientInterceptor on
         │  (connect.py)                  │  SparkSession.client._channel
         │                                │
         │  ExecutePlan ──► span + metrics │  operation_id, row counts,
         │  ReattachExecute ──► span      │  plan metrics, Databricks headers
         │  AnalyzePlan ──► span          │
         └───────────────┬────────────────┘
                         │
                         v
         ┌────────────────────────────────┐
         │  OTel SDK                      │  Configured from spark.otel.*
         │  (auto.py + _export_common.py) │
         │                                │
         │  TracerProvider ──► OTLP HTTP   │  with OAuth/Bearer/Native auth
         │  LoggerProvider ──► OTLP HTTP   │  and UC table routing headers
         │  MeterProvider  ──► OTLP HTTP   │
         └────────────────────────────────┘


    Log export
    ==========

    configure_log_export(spark, catalog="...", schema="...")
         │
         v
    ┌────────────────────────────────┐
    │  OTLPLogHandler                │  Python logging.Handler subclass
    │  (log_export.py)               │
    │                                │
    │  logging.getLogger() ──►       │
    │    format as OTel LogRecord     │
    │    attach trace_id/span_id     │
    │    ──► LoggerProvider          │
    │       ──► OTLP HTTP /v1/logs   │
    └────────────────────────────────┘


    SDP pipelines
    =============

    instrument_sdp(traces_table="...", metrics_table="...")
         │
         v
    ┌────────────────────────────────┐
    │  SdpEventHandler               │  Registered via @on_event_hook
    │  (sdp/lifecycle.py)            │
    │                                │
    │  on_update_start ──► span      │
    │  on_flow_progress ──► span     │  row counts, quality stats,
    │  on_update_complete ──► span   │  source location, backlog
    │                                │
    │  Pending events buffered per   │
    │  update, emitted as trace      │
    │  hierarchy on completion        │
    └────────────────────────────────┘


    UDF tracing (runs on executors)
    ===============================

    @traced_udf("string")
    def my_udf(x): ...
         │
         v
    ┌────────────────────────────────┐
    │  _start_udf_span()             │  Reads traceparent from
    │  (udf.py)                      │  TaskContext properties
    │                                │
    │  Extract parent context        │
    │  Create child span             │
    │  Record: fn name, batch size,  │
    │    task/stage/partition IDs,    │
    │    Databricks job/run context   │
    │                                │
    │  Sampled + per-task span limit  │
    └────────────────────────────────┘
```

## File map

```
pyspark_otel/
│
├── __init__.py          Public API — lazy imports, __all__, instrument/uninstrument
├── config.py            OtelConfig, DatabricksTables, OtelAuthConfig dataclasses
├── auto.py              instrument(spark) — patches SparkSession + DataFrame methods,
│                       configures signal providers through _export_common.py
├── connect.py           Spark Connect gRPC interceptor lifecycle
├── context.py           traced_spark(), inject/clear trace context
├── udf.py               traced_udf, traced_pandas_udf, traced_map_in_pandas, trace_headers
│
├── log_export.py        configure_log_export() — Python logging → OTLP
├── logging_config.py    Log level configuration for pyspark_otel loggers
│
├── sdp/                 instrument_sdp() — SDP pipeline event hook tracing
├── streaming.py         instrument_streaming() — StreamingQueryListener wrapper
│
├── resource.py          DatabricksResourceDetector — workspace/cluster/job attributes
└── tables.py            ensure_otel_tables() — UC table DDL (v2 OTLP schema)
```

Repo-local tools that consume emitted telemetry live outside the runtime SDK:

```
pyspark_otel_tools/
├── telemetry_query.py   SQL queries over OTLP UC tables
├── grafana_job_view.py  Grafana/Tempo/Loki/Prometheus job views
├── mcp_server.py        MCP server for LLM access to telemetry data
└── volume_export.py     JSONL file exporters for UC Volumes/local dirs
```

## Module dependency graph

```
instrument(spark)
  ├── auto.py ─────────── patches methods, configures providers, manages lifecycle
  │   ├── context.py ──── inject_trace_context / traced_spark
  │   ├── _export_common.py signal provider/exporter setup
  │   └── connect.py ──── gRPC interceptor (if Connect session)
  │
  ├── log_export.py ───── independent, no dependency on auto/connect
  │   └── tables.py ───── ensure_table (CREATE TABLE IF NOT EXISTS)
  │
  ├── sdp/
  │   ├── lifecycle.py ── independent event hook lifecycle
  │   ├── sdk.py ──────── SDP OTel provider/exporter setup
  │   └── config.py
  │
  └── udf.py ──────────── runs on executors, reads TaskContext
```

## Mermaid

```mermaid
graph TD
    subgraph User["User Code"]
        INST["instrument(spark)"]
        LOG["configure_log_export(spark)"]
        SDP["instrument_sdp()"]
        UDF["@traced_udf"]
    end

    subgraph Auto["auto.py"]
        PATCH["Patch sql/collect/save/..."]
        TAG["Inject traceparent tag"]
    end

    subgraph Connect["connect.py"]
        INT["ConnectInterceptor<br/>gRPC ClientInterceptor"]
    end

    subgraph Providers["auto.py + _export_common.py"]
        SDK["TracerProvider + LoggerProvider + MeterProvider"]
        AUTH["Auth headers<br/>OAuth / Bearer / Native"]
    end

    subgraph LogExport["log_export.py"]
        HANDLER["OTLPLogHandler<br/>logging.Handler → OTel"]
    end

    subgraph SdpMod["sdp/"]
        HOOK["@on_event_hook<br/>SdpEventHandler"]
        BUF["Pending event buffer<br/>per update_id"]
        SDPSDK["sdp/sdk.py<br/>SDP providers + exporters"]
    end

    subgraph UdfMod["udf.py"]
        CTX["Read traceparent<br/>from TaskContext"]
        SPAN["Create child span<br/>with UDF attributes"]
    end

    subgraph Export["OTLP Export"]
        T["/v1/traces"]
        M["/v1/metrics"]
        L["/v1/logs"]
    end

    INST --> PATCH
    INST --> INT
    PATCH --> TAG
    TAG -->|"spark.addTag()"| T

    INT --> SDK
    SDK --> AUTH
    AUTH --> T
    AUTH --> M
    AUTH --> L

    LOG --> HANDLER
    HANDLER --> L

    SDP --> HOOK
    HOOK --> BUF
    BUF --> SDPSDK
    SDPSDK --> T
    SDPSDK --> M

    UDF --> CTX
    CTX --> SPAN
    SPAN --> T
```
