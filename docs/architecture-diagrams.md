# Architecture Diagrams

This document is the visual companion to [architecture.md](architecture.md).
It gives you three Mermaid views:

1. Python-only instrumentation
2. JVM-only instrumentation
3. The combined full solution across compute models

For implementation detail, see:

- [python/ARCHITECTURE.md](../python/ARCHITECTURE.md)
- [jvm/ARCHITECTURE.md](../jvm/ARCHITECTURE.md)

## Python Component

Use this when you want to explain the low-friction adoption story:
no listener JAR, no Spark plugins, just the Python package.

```mermaid
flowchart LR
    subgraph User["User code"]
        INST["instrument(spark)"]
        TS["traced_spark(...)"]
        LOG["configure_log_export(...)"]
        UDFAPI["traced_pandas_udf / traced_map_in_pandas / traced_apply_in_arrow"]
        SDPAPI["instrument_sdp()"]
    end

    subgraph Auto["Python control plane"]
        AUTO["auto.py<br/>patch sql/actions"]
        TAG["Inject traceparent + Databricks run metadata"]
        BACKOFF["Classic mixed-mode backoff<br/>Python logs/metrics yield to JVM owner"]
    end

    subgraph Connect["Connect / Serverless data plane"]
        INT["connect.py<br/>ConnectInterceptor"]
        SDK["Tracer / Logger / Meter providers"]
        AUTH["Databricks native / OAuth / bearer auth"]
        REFRESH["Refreshing OTLP exporters"]
    end

    subgraph LogExport["Python log path"]
        HANDLER["OTLPLogHandler<br/>logging -> OTel logs"]
    end

    subgraph Udf["Executor-side Python"]
        CTX["Read TaskContext + trace headers"]
        SPAN["Create child UDF spans<br/>attach partition / attempt attrs"]
    end

    subgraph Sdp["SDP pipeline path"]
        HOOK["SdpEventHandler"]
        BUF["Pending update buffer"]
    end

    subgraph Export["Signal export"]
        T["Traces"]
        L["Logs"]
        M["Metrics"]
    end

    subgraph Sinks["Backends"]
        DB["Databricks OTLP / UC tables"]
        EXT["External OTLP fanout<br/>Tempo / Loki / Prometheus / Datadog"]
    end

    INST --> AUTO
    TS --> AUTO
    AUTO --> TAG
    AUTO --> BACKOFF
    AUTO --> INT

    LOG --> HANDLER
    HANDLER --> L

    UDFAPI --> CTX
    CTX --> SPAN
    SPAN --> T

    SDPAPI --> HOOK
    HOOK --> BUF
    BUF --> T
    BUF --> M

    INT --> SDK
    SDK --> AUTH
    AUTH --> REFRESH
    REFRESH --> T
    REFRESH --> L
    REFRESH --> M

    T --> DB
    L --> DB
    M --> DB
    T --> EXT
    L --> EXT
    M --> EXT
```

## JVM Component

Use this when you want to explain the deep classic-cluster story:
real Spark scheduler visibility, task diagnostics, host metrics, and Log4j forwarding.

```mermaid
flowchart LR
    subgraph Spark["Classic Spark runtime"]
        LLB["LiveListenerBus"]
        QEL["QueryExecutionListener hook"]
        PLUG["Executor Spark plugins"]
    end

    subgraph Entry["Driver entry and isolation"]
        LISTENER["OtelSparkListener"]
        QUEUE["Bounded queue<br/>protect Spark listener bus"]
        THREAD["otel-listener thread"]
    end

    subgraph Processor["Event processor"]
        EP["OtelEventProcessor"]
        SM["SpanManager<br/>SQL -> Job -> Stage -> Task"]
        TLOG["TaskLogEmitter"]
        TSPAN["TaskSpanEmitter"]
        METRIC["MetricsRecorder"]
        DIAG["DiagCollector"]
        STREAM["Streaming listeners"]
    end

    subgraph Plugins["Executor plugins"]
        OTP["OtelTaskPlugin"]
        OLP["OtelLogPlugin"]
        HMP["HostMetricsPlugin"]
    end

    subgraph SDK["JVM SDK bootstrap"]
        SETUP["OtelSetup"]
        TP["TracerProvider"]
        LP["LoggerProvider"]
        MP["MeterProvider"]
    end

    subgraph Export["Signal export"]
        T["Traces"]
        L["Logs"]
        M["Metrics"]
    end

    subgraph Sinks["Backends"]
        DB["Databricks OTLP / UC tables"]
        EXT["External OTLP fanout"]
    end

    LLB --> LISTENER
    QEL --> LISTENER
    LISTENER --> QUEUE
    QUEUE --> THREAD
    THREAD --> EP

    EP --> SM
    EP --> TLOG
    EP --> TSPAN
    EP --> METRIC
    EP --> DIAG
    EP --> STREAM

    PLUG --> OTP
    PLUG --> OLP
    PLUG --> HMP

    SM --> TP
    TSPAN --> TP
    TLOG --> LP
    DIAG --> LP
    STREAM --> LP
    METRIC --> MP
    OLP --> LP
    HMP --> MP
    OTP -->|"driver_rpc or direct"| TP

    SETUP --> TP
    SETUP --> LP
    SETUP --> MP

    TP --> T
    LP --> L
    MP --> M

    T --> DB
    L --> DB
    M --> DB
    T --> EXT
    L --> EXT
    M --> EXT
```

## Full Solution

Use this when you want to explain how the repo fits together as one product:

- Python is the only Tier 1 path on Serverless and Connect
- JVM is the deep telemetry path on Classic
- On Classic, Python can create the parent span and the JVM extends it into the Spark tree

```mermaid
flowchart TB
    subgraph Compute["Supported compute models"]
        CLASSIC["Classic Spark cluster"]
        CONNECT["Spark Connect"]
        SERVERLESS["Databricks Serverless"]
        SDP["SDP pipeline"]
    end

    subgraph Python["Python instrumentation plane"]
        AUTO["auto.py<br/>instrument(), traced_spark()"]
        CONN["connect.py<br/>ConnectInterceptor + SDK"]
        LOG["log_export.py"]
        UDF["udf.py"]
        SDPMOD["sdp.py"]
    end

    subgraph JVM["Classic JVM instrumentation plane"]
        LISTENER["OtelSparkListener"]
        PROCESSOR["OtelEventProcessor"]
        SPAN["SpanManager<br/>SQL -> Job -> Stage -> Task"]
        JLOG["Task / framework logs"]
        JMETRIC["Spark / host / diag metrics"]
        PLUGINS["Executor plugins"]
    end

    subgraph Signals["Unified OTel signals"]
        T["Traces"]
        L["Logs"]
        M["Metrics"]
    end

    subgraph Backends["Destinations"]
        DB["Databricks OTLP endpoint<br/>Unity Catalog tables"]
        FANOUT["Optional OTLP fanout<br/>Grafana / Tempo / Loki / Prometheus"]
    end

    CLASSIC --> AUTO
    CLASSIC --> LISTENER
    CONNECT --> AUTO
    CONNECT --> CONN
    SERVERLESS --> AUTO
    SERVERLESS --> CONN
    SDP --> SDPMOD

    AUTO -->|"inject traceparent + run metadata"| LISTENER
    AUTO --> LOG
    AUTO --> UDF
    AUTO --> CONN

    LISTENER --> PROCESSOR
    PROCESSOR --> SPAN
    PROCESSOR --> JLOG
    PROCESSOR --> JMETRIC
    PLUGINS --> JLOG
    PLUGINS --> JMETRIC
    PLUGINS --> SPAN

    CONN --> T
    CONN --> L
    CONN --> M
    LOG --> L
    UDF --> T
    SDPMOD --> T
    SDPMOD --> M

    SPAN --> T
    JLOG --> L
    JMETRIC --> M

    T --> DB
    L --> DB
    M --> DB
    T --> FANOUT
    L --> FANOUT
    M --> FANOUT
```

## Demo Framing

If you need one fast explanation for a live audience:

- Start with the Python diagram to explain the easy adoption path.
- Use the full-solution diagram to explain runtime coverage.
- Use the JVM diagram only when the audience cares about Spark internals, skew, spill, GC, or executor diagnostics.
