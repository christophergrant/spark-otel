# MCP Server

This repo includes an MCP server tool that queries the OTEL tables emitted by the listener and Python SDK. It is not part of the core `pyspark_otel` runtime package.

This is intended for questions such as:

- "Summarize Databricks job `123` run `456`"
- "Which Spark jobs spilled the most over the last 7 days?"
- "Show recent WARN/ERROR logs for run `456`"

## Setup

Run it from a checkout of this repo with the repo-local tools dependency group:

```bash
cd python
uv sync --group tools
```

## Configuration

Set either explicit fully-qualified tables:

```bash
export PYSPARK_OTEL_MCP_WAREHOUSE_ID="<warehouse-id>"
export PYSPARK_OTEL_DATABRICKS_TRACES_TABLE="main.otel.otel_spans"
export PYSPARK_OTEL_DATABRICKS_LOGS_TABLE="main.otel.otel_logs"
export PYSPARK_OTEL_DATABRICKS_METRICS_TABLE="main.otel.otel_metrics"
```

Or set a destination and use the default table names:

```bash
export PYSPARK_OTEL_MCP_WAREHOUSE_ID="<warehouse-id>"
export PYSPARK_OTEL_DATABRICKS_DESTINATION="main.otel"
```

Optional auth overrides:

```bash
export DATABRICKS_HOST="https://<workspace>.cloud.databricks.com"
export DATABRICKS_CONFIG_PROFILE="<profile>"
```

## Run

```bash
PYTHONPATH=tools uv run --group tools python -m pyspark_otel_tools.mcp_server
```

You can also pass flags directly:

```bash
PYTHONPATH=tools uv run --group tools python -m pyspark_otel_tools.mcp_server \
  --host "https://<workspace>.cloud.databricks.com" \
  --profile "<profile>" \
  --warehouse-id "<warehouse-id>" \
  --catalog "main" \
  --schema "otel"
```

## Tools

- `describe_databricks_run`: spans plus correlated WARN/ERROR logs for a Databricks job/run
- `draft_databricks_run_rca`: structured RCA draft from spans, WARN/ERROR logs, and spill signals for a Databricks job/run
- `top_spill_jobs`: ranks Spark jobs by spill, preferring task logs and falling back to stage spill metrics
- `recent_error_logs`: recent WARN/ERROR/FATAL logs, optionally scoped to a Databricks job/run

## Test

The core SDK pytest default only collects `tests/`. Run repo-local tool tests explicitly:

```bash
PYTHONPATH=tools uv run --group tools python -m pytest tools/tests -q
```

## Notes

- Spill ranking uses task logs when available because they include both disk and memory spill.
- If delivered logs do not exist, the server falls back to `spark.stage.shuffle.spill.disk` metrics. That fallback only covers disk spill.
- The server expects OTEL traces to exist. Spill ranking also benefits from metrics and/or delivered logs.
