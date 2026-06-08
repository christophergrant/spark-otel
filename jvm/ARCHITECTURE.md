# JVM Architecture

## How it works

```
    Spark Application
    =================

    LiveListenerBus (Spark's shared event queue)
         │
         │  onJobStart, onStageCompleted, onTaskEnd, ...
         v
    ┌─────────────────────────────────┐
    │  OtelSparkListener              │  Enqueues instantly (never blocks Spark)
    │  spark.extraListeners           │
    └──────────────┬──────────────────┘
                   │
                   v
    ┌─────────────────────────────────┐
    │  Dedicated "otel-listener"      │  Single-thread executor with bounded queue
    │  processing thread              │  (default 10,000 events; drops oldest on overflow)
    └──────────────┬──────────────────┘
                   │
                   v
    ┌─────────────────────────────────────────────────────────────┐
    │  OtelEventProcessor                                         │
    │                                                             │
    │  ┌─────────────┐  ┌──────────────┐  ┌───────────────────┐  │
    │  │ SpanManager  │  │ MetricsRec.  │  │  TaskLogEmitter   │  │
    │  │              │  │              │  │                   │  │
    │  │ SQL ─► Job   │  │ job duration │  │ per-task logs     │  │
    │  │  ├─► Stage   │  │ stage I/O    │  │ with metrics      │  │
    │  │  └──► Task   │  │ task shuffle │  │                   │  │
    │  └─────────────┘  └──────────────┘  └───────────────────┘  │
    │                                                             │
    │  ┌─────────────┐  ┌──────────────┐  ┌───────────────────┐  │
    │  │ DiagCollect. │  │ Streaming    │  │ QueryExecution    │  │
    │  │              │  │ Listener     │  │ Listener          │  │
    │  │ thread dumps │  │              │  │                   │  │
    │  │ heap histos  │  │ batch stats  │  │ SQL success/fail  │  │
    │  └─────────────┘  └──────────────┘  └───────────────────┘  │
    └──────────────────────┬──────────────────────────────────────┘
                           │
                           v
    ┌─────────────────────────────────┐
    │  OtelSetup                      │
    │                                 │
    │  TracerProvider ─► OTLP /traces │
    │  MeterProvider  ─► OTLP /metrics│
    │  LoggerProvider ─► OTLP /logs   │
    │                                 │
    │  Auth: OAuth ► Bearer ► Native  │
    └─────────────────────────────────┘


    Executor-side (SparkPlugins)
    ============================

    ┌─────────────────────┐  ┌──────────────────┐  ┌───────────────┐
    │ OtelTaskPlugin      │  │ OtelLogPlugin     │  │ HostMetrics   │
    │                     │  │                   │  │ Plugin        │
    │ task start/end span │  │ Log4j WARN+       │  │               │
    │ shuffle, GC, spill  │  │ forwarding        │  │ /proc reader  │
    │                     │  │                   │  │ CPU, mem, I/O │
    │ ──► driver via RPC  │  │ ──► driver or     │  │               │
    │  or direct export   │  │     direct export │  │ ──► OTel SDK  │
    └─────────────────────┘  └──────────────────┘  └───────────────┘
```

## File map

```
jvm/src/main/scala/com/databrickslabs/otel/spark/
│
├── OtelSparkListener.scala          Entry point (spark.extraListeners)
├── OtelEventProcessor.scala         Core event handler on dedicated thread
├── OtelSetup.scala                  SDK init: TracerProvider, MeterProvider, LoggerProvider
├── OtelExporterFactory.scala        Builds OTLP exporters (HTTP, gRPC, Zerobus)
├── ListenerConfig.scala             Parses all spark.otel.* config keys
├── HeaderCodec.scala                OTLP header encoding
│
├── trace/                           Span lifecycle
│   ├── SpanManager.scala            SQL → Job → Stage hierarchy + links
│   ├── SqlSpanHandler.scala         SQL execution start/end
│   ├── JobSpanHandler.scala         Job start/end
│   ├── StageSpanHandler.scala       Stage submit/complete + Photon detection
│   ├── TraceContextRegistry.scala   Stage → traceparent (for executor correlation)
│   ├── TraceContextCache.scala      Executor-side RPC context lookup
│   └── SpanDataMessages.scala       Serializable span payloads for RPC
│
├── task/                            Task telemetry
│   ├── TaskAttributes.scala         Shared attribute extraction
│   ├── TaskLogEmitter.scala         Task → OTel log record
│   ├── TaskSpanEmitter.scala        Task → OTel span (driver-side)
│   └── AdaptiveTaskSampler.scala    Welford outlier detection + circuit breaker
│
├── metrics/                         OTel metrics
│   ├── MetricsRegistry.scala        Instrument definitions (histograms, counters)
│   ├── MetricsRecorder.scala        Records job/stage/task/executor metrics
│   ├── CodahaleOtelReporter.scala   Codahale → OTel bridge
│   ├── OtelHolder.scala             Global SDK reference for plugins
│   └── LoggingExporters.scala       Diagnostic exporter wrappers
│
├── auth/                            Authentication
│   ├── AuthHeaderProvider.scala     Trait + OAuth/SDK/DBUtils providers
│   ├── DatabricksAuth.scala         OAuth2 client credentials flow
│   ├── StaticTokenAuthProvider.scala Bearer token
│   └── ConnectionValidator.scala    Pre-flight endpoint check
│
├── executor/                        Executor SparkPlugin
│   ├── OtelTaskPlugin.scala         Task start/end spans on executor
│   ├── DriverSpanReceiver.scala     Driver queue for executor span RPC
│   ├── RpcSpanExporter.scala        Executor → driver span transport
│   └── ReconstructedSpanData.scala  Driver-side span reconstruction
│
├── host/                            Host metrics SparkPlugin
│   ├── HostMetricsPlugin.scala      /proc reader on driver + executors
│   ├── ProcReader.scala             Linux /proc parser
│   ├── HostMetricsRecorder.scala    Delta computation + recording
│   └── HostMetricsSnapshot.scala    Serializable host snapshot
│
├── streaming/                       Structured Streaming
│   ├── StreamingLogEmitter.scala    Query progress → OTel logs
│   └── StreamingMetricsRecorder.scala  Throughput, state, watermark metrics
│
├── diag/                            JVM diagnostics
│   ├── DiagCollector.scala          Periodic collection scheduler
│   ├── ThreadDumpEmitter.scala      Thread dump → OTel log
│   └── HeapHistogramEmitter.scala   Heap histo → OTel log
│
├── databricks/                      Databricks add-on layer
│   ├── DatabricksDetector.scala     Workspace/cluster/job resource attributes
│   └── DatabricksAuthResolver.scala DBUtils → SDK auth chain
│
└── connect/                         Spark Connect (JVM-side helpers)
    ├── ConnectInstrumentation.scala gRPC stub replacement
    └── SparkConnectTracer.scala     Connect operation tracing
```

## Mermaid

```mermaid
graph TD
    subgraph Spark["Spark Application"]
        LLB["LiveListenerBus"]
    end

    subgraph Listener["OtelSparkListener (enqueue)"]
        Q["Bounded Queue<br/>10,000 events"]
    end

    subgraph Thread["otel-listener thread"]
        EP["OtelEventProcessor"]
        SM["SpanManager<br/>SQL→Job→Stage→Task"]
        MR["MetricsRecorder"]
        TLE["TaskLogEmitter"]
        TSE["TaskSpanEmitter"]
        DC["DiagCollector"]
        SL["StreamingListener"]
        QEL["QueryExecutionListener"]
    end

    subgraph SDK["OtelSetup"]
        TP["TracerProvider"]
        MP["MeterProvider"]
        LP["LoggerProvider"]
    end

    subgraph Export["OTLP Export"]
        T["/v1/traces"]
        M["/v1/metrics"]
        L["/v1/logs"]
    end

    subgraph Executors["Executor SparkPlugins"]
        OTP["OtelTaskPlugin<br/>task spans"]
        OLP["OtelLogPlugin<br/>Log4j forwarding"]
        HMP["HostMetricsPlugin<br/>/proc metrics"]
    end

    LLB --> Q
    Q --> EP
    EP --> SM
    EP --> MR
    EP --> TLE
    EP --> TSE
    EP --> DC
    EP --> SL
    EP --> QEL

    SM --> TP
    MR --> MP
    TLE --> LP
    TSE --> TP
    DC --> LP
    SL --> LP
    QEL --> LP

    TP --> T
    MP --> M
    LP --> L

    OTP -->|"driver_rpc"| EP
    OTP -->|"direct"| T
    OLP --> LP
    HMP --> MP
```
