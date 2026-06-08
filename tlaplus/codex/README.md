# Codex TLA+ Assessment

This folder contains a focused TLA+ assessment of the repo's stateful telemetry
lifecycles.

Scope:
- `JvmListenerLifecycle.tla`: JVM listener init, bounded enqueue/drop behavior,
  processing, and best-effort flush on application end.
- `PythonAutoConnectLifecycle.tla`: Python `auto.py` and `connect.py`
  instrumentation lifecycle, idempotent patching, and singleton interceptor
  ownership.
- `PythonSdpBuffer.tla`: SDP event buffering, bounded per-update memory, drop
  accounting, and terminal emission.

The models are intentionally small. They do not try to encode Spark or OTLP in
full; they isolate the concurrency and lifecycle rules that are easy to regress.

Run locally with TLC:

```bash
JAR=/path/to/tla2tools.jar
java -cp "$JAR" tlc2.TLC tlaplus/codex/JvmListenerLifecycle.tla
java -cp "$JAR" tlc2.TLC tlaplus/codex/PythonAutoConnectLifecycle.tla
java -cp "$JAR" tlc2.TLC tlaplus/codex/PythonSdpBuffer.tla
```

Each module has a matching `.cfg` file with a small finite model.

For tractability, the configs cap abstract counters such as processed-event and
dropped-event totals. The caps are for model checking only; they are not claims
about runtime limits in the implementation.

The assessment summary is in `ASSESSMENT.md`.
