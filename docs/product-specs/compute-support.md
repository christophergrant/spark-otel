# Compute Support Specification

## Principle

Every feature, fix, and change must be evaluated against all supported compute configurations. A change that works on Classic but breaks Serverless is incomplete.

## Supported configurations

### Tier 1 — Must work, must be tested

| Configuration | How it's tested |
|--------------|----------------|
| Classic (Job/All-Purpose) | `make test-jvm` (unit + E2E with local Spark) |
| Spark Connect (client) | `python -m pytest tests/` (unit + mock gRPC) |
| Serverless | `python -m pytest tests/` (same Connect interceptor code) |

### Tier 2 — Must work, tested via integration suites

| Configuration | How it's tested |
|--------------|----------------|
| Docker Container Services (LTS) | Databricks integration validation |
| Docker Container Services (vnext) | Databricks integration validation |
| SDP pipelines (classic compute) | `python -m pytest tests/test_sdp.py` |

### Tier 3 — Best effort

| Configuration | Notes |
|--------------|-------|
| OSS Spark (non-Databricks) | Works with explicit endpoint + auth config |
| SDP on serverless | Packages pre-installed on env v4+ |

## Change checklist

When modifying code, consider these impact areas:

### Shared code (affects all configs)
- `ListenerConfig.scala` — config parsing used by JVM listener and plugins (includes `protocol` for HTTP/gRPC selection)
- `pyproject.toml` — Python dependencies used by Connect, SDP, and auto-instrumentation (gRPC exporter is an optional dependency)
- `auto.py` — patches `SparkSession.sql`, used on both classic and Connect
- `__init__.py` — public API surface

### Classic-only
- `OtelSparkListener.scala`, `OtelEventProcessor.scala` — JVM event processing
- `OtelSetup.scala` — JVM SDK initialization
- `SparkPlugins` — `OtelLogPlugin`, `HostMetricsPlugin`, `OtelTaskPlugin`
- `trace/`, `task/`, `metrics/` — driver-side signal handlers

### Connect/Serverless-only
- `connect.py` — gRPC interceptor and Python SDK configuration
- OTLP exporter imports must be guarded with `try/except ImportError`

### SDP-only
- `sdp.py` — event hook instrumentation

### Auth (affects all)
- `auth/` package — used by driver, executors, and Python SDK
- `databricks/` package — auto-detection used everywhere

## Endpoint resolution

All instrumentation paths resolve the OTLP endpoint the same way:

1. Explicit: `spark.otel.exporter.otlp.endpoint`
2. Databricks auto-detect: `spark.databricks.workspaceUrl` → `https://{host}/api/2.0/otel`
3. Default: `http://localhost:4318`

This logic lives in:
- JVM: `OtelSetup.resolveEndpoint()` + `DatabricksDetector.resolveEndpoint()`
- Python: `connect._configure_sdk()` reads `spark.otel.exporter.otlp.endpoint`
- Executor: `OtelLogExecutorPlugin` receives resolved endpoint from driver via `extraConf`
