# Customization Hooks

Use hooks when you need to drop generated spans, redact attributes, or add final attributes to spans created by `pyspark-otel`.

Hooks are process-wide and apply to future instrumentation work in the current Python process. Register hooks before calling `instrument(...)` when possible.

## Attribute Filtering

Drop sensitive or noisy attributes before they reach a span:

```python
from pyspark_otel.hooks import configure_instrumentation_hooks

SENSITIVE_KEYS = {"db.query.text", "spark.path", "spark.option.password"}


def keep_attribute(key, value, context):
    return key not in SENSITIVE_KEYS


configure_instrumentation_hooks(attribute_filter=keep_attribute)
```

Attribute filters are best-effort. If the filter raises, the package logs a debug message and keeps user code running.

## Span Filtering

Skip spans while still running the underlying Spark call:

```python
from pyspark_otel.hooks import configure_instrumentation_hooks


def keep_span(name, attrs, context):
    if context.operation in {"DataFrame.show", "DataFrame.take"}:
        return False
    return True


configure_instrumentation_hooks(span_filter=keep_span)
```

Use this for noisy exploratory notebook actions, synthetic probes, or workloads where only a subset of Spark operations should count toward telemetry volume.

## Span Hook

Add attributes to spans immediately after the package creates them:

```python
from pyspark_otel.hooks import configure_instrumentation_hooks


def enrich_span(span, attrs, context):
    span.set_attribute("team.name", "data-platform")
    span.set_attribute("spark.otel.instrumentation", context.instrumentation)


configure_instrumentation_hooks(span_hook=enrich_span)
```

Keep hook code fast and side-effect-light. Hook failures are swallowed so application code is not destabilized.

## Reset Hooks

Clear hooks in tests or notebooks when you want a clean process:

```python
from pyspark_otel.hooks import reset_instrumentation_hooks

reset_instrumentation_hooks()
```

## Context Fields

Hook callbacks receive a `SpanHookContext` with:

| Field | Meaning |
| --- | --- |
| `signal` | Signal being customized, usually `traces`. |
| `instrumentation` | Package component that created the telemetry. |
| `operation` | Spark, Connect, or helper operation name. |
| `spark_session` | Spark session when available. |
| `request` | Connect or runtime request object when available. |
| `method` | Method name when available. |
| `extra` | Component-specific context. |

## Production Guidance

- Prefer `privacy="safe"` and built-in capture controls for broad policy.
- Use hooks for workload-specific filtering and enrichment.
- Do not fetch secrets or call remote systems from hooks.
- Keep hooks deterministic; they run on the driver hot path for generated spans.
