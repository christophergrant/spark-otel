# Databricks Apps Producer

This is a minimal Databricks Apps source directory. It emits one span, log, and
metric per HTTP request.

## Configure

Set these app environment variables:

```text
OTEL_CATALOG=main
OTEL_SCHEMA=otel
OTEL_SERVICE_NAME=otel-demo-apps
```

The app must also be able to import `pyspark_otel`. In practice, either attach
a base environment that includes the wheel, or copy the built wheel into this
source directory and add it to `requirements.txt`.

## Deploy Shape

```bash
databricks workspace import-dir python/examples/databricks/app \
  "$WORKSPACE_DIR/app" \
  --overwrite \
  --profile "$DATABRICKS_PROFILE"

databricks apps create spark-otel-python-demo \
  --description "spark-otel Python telemetry demo" \
  --profile "$DATABRICKS_PROFILE"

databricks apps deploy spark-otel-python-demo \
  --source-code-path "$WORKSPACE_DIR/app" \
  --skip-validation \
  --profile "$DATABRICKS_PROFILE"
```

After deployment, request the app URL once. The response includes the table set
the app is writing to.
