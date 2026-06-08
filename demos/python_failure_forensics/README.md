# Python Failure Forensics

Use this story when you need to show that the Python package alone can export
useful traces, logs, and metrics without the JVM listener path.

## What It Proves

- `instrument(spark)` creates usable spans on notebook or serverless compute.
- `configure_log_export()` produces correlated Python logs.
- `traced_spark()` gives one parent span for a pipeline step.
- UDF wrappers preserve trace context into executor-side code.
- Python metrics land in the same telemetry plane as spans and logs.

## Run It

Use the Databricks example bundle:

```bash
cd python/examples/databricks
uv run python lifecycle.py deploy
uv run python lifecycle.py run
uv run python lifecycle.py destroy
```

The serverless CPU notebook and App examples are the best starting points for
this story.
