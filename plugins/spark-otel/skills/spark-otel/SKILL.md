---
name: spark-otel
description: "Use for OpenTelemetry or Spark OTel work in this repo: telemetry schemas, Spark listener/event processing, OTLP export, Databricks auth/export paths, Spark Connect, Serverless, SDP, Python SDK instrumentation, and spark.otel config behavior."
---

# Spark OTel

Assume OTel and Spark basics. Spend tokens on this repo's invariants.

## First Checks

- Classify the compute surface: Classic JVM listener, Spark Connect, Serverless, SDP, or Docker DCS.
- If shared code changes, check all surfaces. Classic-only correctness is insufficient when Python is the Serverless instrumentation point.
- Start from `AGENTS.md`, then use `docs/architecture.md` and `docs/references/config-keys.md` only as needed.
- Treat telemetry data as sensitive: SQL text, table names, stack traces, host data, and auth material need explicit handling.

## Code Map

- JVM entry points: `OtelSparkListener.scala`, `OtelEventProcessor.scala`, `OtelSetup.scala`, `ListenerConfig.scala`.
- JVM signal handlers: `trace/`, `task/`, `metrics/`, `streaming/`, `host/`, `executor/`.
- Python entry points: `python/pyspark_otel/auto.py`, `connect.py`, `sdp.py`, `instrumentation.py`.
- Schema/config docs: `docs/configuration.md`, `docs/references/config-keys.md`, `python/docs/telemetry-schema.md`.
- Wire-format tests: `OtelExportE2ESuite`, `OtlpHttpCollector`, Python in-memory test fixtures.

## Install Paths

- Do not assume PyPI or Maven. Check repo docs/releases first; current docs point at GitHub release wheels/JARs or repo-built artifacts.
- Python notebook/Connect/Serverless/SDP: use `%pip install /path/to/pyspark_otel-<version>-py3-none-any.whl`, then restart Python if Databricks requires it.
- Python jobs: prefer a wheel task/library or cluster/job library path over notebook-only `%pip`.
- Serverless: no JVM listener or init script. Use the Python wheel; add the serverless startup companion wheel only when zero-code autostart is required.
- Classic JVM listener: use the assembly JAR plus init script so the JAR is on the classpath before Spark starts. `%pip` does not install the JVM listener.
- Databricks Classic all-in-one setup: upload JAR, Python wheel, and `init_otel.sh`/`init_copy_volume.sh` to a UC Volume; configure the init script and `spark.otel.*` keys on the cluster/job.
- OSS Spark/local: use the Python wheel for Python instrumentation; use the assembly JAR with `--jars` or `spark.jars` plus listener/query-listener config for JVM instrumentation.
- Local repo dev: use `make assembly-jvm` for the listener JAR and install the Python package from `python/` in an isolated env.

## ZeroBus / Databricks OTLP

- Distinguish the two paths: Python exporters call the workspace `/api/2.0/otel` OTLP endpoint; the JVM ZeroBus path uses `spark.otel.exporter.connector=streaming_grpc`.
- Setting `spark.otel.exporter.zerobus.server.endpoint` implies `streaming_grpc` unless `spark.otel.exporter.connector` is explicitly set.
- `streaming_grpc` requires `spark.otel.exporter.zerobus.server.endpoint`, a workspace endpoint, OAuth client id/secret, and table routing for every enabled signal.
- The workspace endpoint can be derived only when `spark.otel.exporter.otlp.endpoint` ends with `/api/2.0/otel`; otherwise set `spark.otel.exporter.zerobus.workspace.endpoint`.
- Static bearer token auth is not supported for `streaming_grpc`; use `spark.otel.auth.client.id` and `spark.otel.auth.client.secret`.
- `spark.otel.databricks.destination=<catalog>.<schema>` expands to `otel_spans`, `otel_logs`, and `otel_metrics`; explicit per-signal table keys override it.
- `/api/2.0/otel` writes to Unity Catalog tables managed by the platform endpoint. Treat generated physical schemas as evolving; validate query-facing contracts instead of assuming fixed DDL.
- Serverless has no JVM listener or ZeroBus streaming connector path. Use Python export to `/api/2.0/otel`.
- Executor-side direct export or log forwarding with `streaming_grpc` needs propagated OAuth credentials; if `spark.otel.executor.propagate.secrets=false`, auth fails or warns/fails fast depending on config.
- `spark.otel.exporter.zerobus.max.inflight` and `spark.otel.exporter.zerobus.recovery` are backpressure/reconnect knobs; review them when changing exporter throughput behavior.
- The ZeroBus Java exporter lives in patched OTel Java code and depends on internal OTel Java APIs. Upstream OTel Java bumps can break compilation; run `./scripts/bootstrap-jvm.sh --force` and `cd jvm && sbt compile` after dependency changes.

## Rules

- Keep config under `spark.otel.<signal>.<setting>` unless preserving compatibility with an existing key.
- Guard optional Databricks JVM classes with `ClassNotFoundException`; guard Python OTLP imports with `try/except ImportError`.
- Do not block Spark listener callbacks. Keep heavy work behind queues, processors, exporters, or schedulers.
- No `System.exit`; no production `Thread.sleep`; no hardcoded workspace URLs.
- Make fail-fast behavior deliberate: startup validation should warn by default and raise only when configured to do so.
- Do not leak tokens, OAuth secrets, headers, or secret-resolved values in logs, spans, metrics, exceptions, or tests.
- Any new attribute, metric, span name, log field, or table column needs schema intent, cardinality review, and tests.
- Prefer bounded queues and explicit drop/circuit-breaker behavior over unbounded telemetry buffering.

## Validation

- JVM-only change: run the closest Scala suite, then `make test-jvm` when practical.
- Python-only change: run the closest pytest file, then `cd python && python -m pytest tests/ -v` when practical.
- Shared behavior/config/schema/export change: run both JVM and Python coverage, and update docs/tests together.
- Exporter/wire behavior: assert emitted payloads, not only object construction.
- Final response should name impacted compute surfaces and commands run.
