# Databricks Python Products Demo

This is the Python-only Databricks demo track. Every producer writes to the
same three Unity Catalog OTLP tables:

```text
<catalog>.<schema>.otel_spans
<catalog>.<schema>.otel_logs
<catalog>.<schema>.otel_metrics
```

## Layout

| Path | Runs in | Purpose |
| --- | --- | --- |
| [`notebooks/live_viewer.py`](notebooks/live_viewer.py) | Serverless notebook | Interactive streaming viewer with one `display()` per signal type |
| [`notebooks/serverless_cpu.py`](notebooks/serverless_cpu.py) | Serverless notebook or job | Minimal Serverless CPU producer |
| [`notebooks/serverless_gpu_ai.py`](notebooks/serverless_gpu_ai.py) | Serverless GPU / AI notebook | Minimal GPU worker producer |
| [`sdp/serverless_sdp.py`](sdp/serverless_sdp.py) | Serverless SDP / Lakeflow pipeline | Minimal pipeline producer |
| [`model_serving/model.py`](model_serving/model.py) | Databricks Model Serving | Minimal custom model code |
| [`app/app.py`](app/app.py) | Databricks Apps | Minimal HTTP app producer |

## Shared Config

Use the same values everywhere:

```text
catalog = main
schema = otel
service prefix = otel-demo
```

The notebooks use widgets named `catalog`, `schema`, and `service_name`.
Model Serving and Apps use environment variables:

```text
OTEL_CATALOG=main
OTEL_SCHEMA=otel
OTEL_SERVICE_NAME=otel-demo-apps
```

For Model Serving, use `OTEL_SERVICE_NAME=otel-demo-model-serving`.

## Prerequisites

1. Pick a workspace profile and target schema.

   ```bash
   export DATABRICKS_PROFILE=DEFAULT
   export OTEL_CATALOG=main
   export OTEL_SCHEMA=otel
   ```

2. Make sure the workspace can run Serverless jobs, Serverless pipelines,
   Databricks Apps, and Model Serving endpoints.

## Full Lifecycle

From this directory, use the lifecycle wrapper. It builds the local wheel,
uploads it into the bundle workspace root with a unique build path, deploys the
bundle, runs the demo, and cleans up before destroy.

```bash
cd python/examples/databricks

uv run python lifecycle.py deploy
uv run python lifecycle.py run
uv run python lifecycle.py destroy
```

The wrapper writes `.demo-state.json` locally so `run` and `destroy` use the
same generated app name, Model Serving endpoint name, and uploaded wheel path as
`deploy`. The file is ignored by git.

The bundle creates:

- a managed schema resource for `<catalog>.<schema>`
- the interactive viewer notebook at
  `${workspace.file_path}/notebooks/live_viewer`
- the Serverless CPU and Serverless GPU / AI producer notebooks
- a Serverless SDP pipeline
- a Databricks App that emits startup telemetry
- a Model Serving registration/update task that creates a custom pyfunc
  endpoint, queries it, and emits prediction telemetry
- a launch job that prepares tables, starts the App, runs the notebook
  producers, refreshes the SDP pipeline, and prints a row-count summary
- a cleanup job that deletes the Model Serving endpoint/model and drops the
  generated OTLP tables before `bundle destroy`

## Recommended Run Order

1. Deploy the bundle:

   ```bash
   uv run python lifecycle.py deploy
   ```

2. Open the synced viewer notebook on Serverless notebook compute:
   `${workspace.file_path}/notebooks/live_viewer`.
   Set `catalog`, `schema`, and `service_prefix=otel-demo`, then run all cells.
   Leave it open; the three streaming `display()` calls are the live console.

3. Run the bundle launch job:

   ```bash
   uv run python lifecycle.py run
   ```

   The viewer should update as the job writes spans, logs, and metrics.

4. Destroy the full stack:

   ```bash
   uv run python lifecycle.py destroy
   ```

The destroy path runs `cleanup_demo` first, then `databricks bundle destroy
--auto-approve`, then removes the bundle workspace root that held the uploaded
wheel.

You can still run individual resources with `databricks bundle run`, but the
wrapper is the reproducible path because it keeps the bundle variables and wheel
path consistent across deploy, run, and destroy.

## Sanity Queries

After running producers, the viewer should update automatically. You can also
query the tables directly:

```sql
SELECT
  variant_get(resource.attributes, '$["databricks.surface"]', 'STRING') AS surface,
  service_name,
  count(*) AS spans
FROM <catalog>.<schema>.otel_spans
WHERE date >= current_date() - INTERVAL 1 DAY
GROUP BY surface, service_name
ORDER BY spans DESC;

SELECT
  variant_get(resource.attributes, '$["databricks.surface"]', 'STRING') AS surface,
  service_name,
  severity_text,
  count(*) AS logs
FROM <catalog>.<schema>.otel_logs
WHERE date >= current_date() - INTERVAL 1 DAY
GROUP BY surface, service_name, severity_text
ORDER BY logs DESC;

SELECT
  variant_get(resource.attributes, '$["databricks.surface"]', 'STRING') AS surface,
  service_name,
  name,
  metric_type,
  count(*) AS points
FROM <catalog>.<schema>.otel_metrics
WHERE date >= current_date() - INTERVAL 1 DAY
GROUP BY surface, service_name, name, metric_type
ORDER BY points DESC;
```

## Notes

- "Same table" means the same three OTLP signal tables, one per signal type.
- This is a focused Python telemetry bundle with its own resources and launch job.
- Model Serving should use endpoint `telemetry_config` for UC table export.
  The model code calls `instrument_model_serving()` without `catalog` or
  `schema`, and request trace context is carried through the optional
  `_otel_traceparent` payload field.
- If the target workspace does not have Model Serving entitlement, the
  `model_serving` task reports the failure in its notebook output and the rest
  of the demo still runs.
