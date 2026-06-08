# spark-otel — Agent Guidelines

> This file is a table of contents, not an encyclopedia.
> Keep it under ~120 lines. Deep knowledge lives in `docs/`.

## Project

OpenTelemetry instrumentation for Apache Spark across **all Databricks compute models**:
Classic (Job/All-Purpose), Spark Connect, Serverless, and SDP pipelines.

Every change must be evaluated against all supported compute configurations.
A feature that works on Classic but breaks on Serverless is not done.

## Core beliefs

1. Observability must not destabilize the platform it observes.
2. Databricks users should get useful telemetry with minimal configuration.
3. OSS Spark users should have explicit, deterministic configuration paths.
4. Runtime overhead is a product feature, not an afterthought.
5. Cross-runtime consistency matters more than adding one-off features.
6. Startup misconfiguration should fail fast when requested, not fail silently.
7. Telemetry schemas and attribute conventions should be deliberate and versioned.

## Quick start

```bash
make build                                # compile JVM code in jvm/
make test-jvm                             # Scala suite
make assembly-jvm                         # listener fat JAR
make assembly-profiler-jvm                # profiler JAR
cd python && python -m pytest tests/ -v  # Python suite
```

## Compute configurations

| Config | Instrumentation | Artifact | Key files |
|--------|----------------|----------|-----------|
| **Classic** | Scala SparkListener (JVM) | Assembly JAR | `OtelSparkListener`, `OtelEventProcessor` |
| **Connect** | Python gRPC interceptor | pip package | `connect.py` |
| **Serverless** | Python gRPC interceptor | pip package | `connect.py` (same as Connect) |
| **SDP** | Python event hook | pip package | `sdp.py` |
| **Docker (DCS)** | Classic + init script | Assembly JAR | `scripts/install-databricks.sh` |

When modifying shared components (`ListenerConfig`, `OtelSetup`, `pyproject.toml`, `auto.py`), verify
the change works for all configs. The Python SDK serves both classic (context propagation)
and serverless (sole instrumentation point) — breakage in either is a regression.

## Architecture

See [docs/architecture.md](docs/architecture.md) for full details.

Key invariant: dependencies flow **inward** only:

```
auth/  databricks/  executor/     (leaf packages — no cross-deps)
   \       |         /
     OtelSetup.scala              (orchestrates SDK init)
        |
  OtelEventProcessor.scala        (receives Spark events, dedicated thread)
        |
  trace/  task/  metrics/  host/  (signal-specific handlers)
```

## Coding conventions

- Language: Scala 2.13 (JVM), Python 3.10+ (SDK)
- Indentation: 2 spaces (Scala), 4 spaces (Python)
- No `var` unless `@volatile` for plugin lifecycle
- Guard Databricks-only classes with `try/catch ClassNotFoundException`
- Config keys: `spark.otel.<signal>.<setting>`
- All auth providers implement `AuthHeaderProvider` trait
- Python OTLP imports must be guarded with `try/except ImportError`

## Testing

- Scala: ScalaTest (AnyFunSuite + Matchers)
  - `testutil/InMemoryOtel` for SDK testing without network
  - `OtelExportE2ESuite` for wire-format assertions with `OtlpHttpCollector`
- Python: pytest
  - `conftest.py` provides `otel_env` fixture with in-memory tracer
  - `tests/integration/` requires PySpark + assembly JAR
  - `tests/databricks/` requires live cluster + pytester

## Security

- Prefer native Databricks auth; support OAuth and static tokens
- Never commit secrets in Spark configs, tests, or docs
- Telemetry may include SQL text, table names, stack traces — treat as sensitive
- New attributes/log fields must be reviewed for PII/secrets exposure
- Failure logs must not leak credential values

## Documentation map

| Path | What it contains |
|------|-----------------|
| [docs/architecture.md](docs/architecture.md) | Module map, compute matrix, data flow |
| [docs/design-docs/](docs/design-docs/) | Design decisions |
| [docs/product-specs/](docs/product-specs/) | Feature specifications |
| [docs/references/](docs/references/) | Config keys, Spark APIs |
| [docs/reliability.md](docs/reliability.md) | Reliability objectives and runbook |
| [docs/security.md](docs/security.md) | Security posture and checklist |
| [scripts/](scripts/) | Build, validation, and documentation helpers |

## Commit style

- Descriptive subject line, imperative mood
- Keep commits focused; one logical change per commit
- Always run `make test-jvm` and `cd python && python -m pytest tests/` before committing

## Forbidden patterns

- Never import `sun.*` or `com.sun.*` packages
- Never use `Thread.sleep` in production code (use schedulers)
- Never call `System.exit` (let Spark manage JVM lifecycle)
- Never hardcode Databricks workspace URLs
- Never skip `ClassNotFoundException` guards for optional dependencies
- Never add Python OTLP exporter imports without `try/except ImportError`
- Never assume a feature works on all compute configs without checking
