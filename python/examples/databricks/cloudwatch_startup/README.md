# Databricks CloudWatch OTel Startup Wheel

This is a small companion wheel for Databricks Serverless base environments
that should export normal Python logging records directly to CloudWatch Logs.

The wheel installs a top-level `.pth` file that imports
`cloudwatch_otel_startup` before workload code runs. The module waits for
Databricks `dbutils`, resolves a Unity Catalog service credential, creates the
CloudWatch log group and stream if needed, and configures
`pyspark_otel.cloudwatch.configure_cloudwatch_log_export()`.

Build-time configuration is baked into the wheel with
`CLOUDWATCH_OTEL_STARTUP_CONFIG_JSON`:

```bash
CLOUDWATCH_OTEL_STARTUP_CONFIG_JSON='{
  "service_credential": "pyspark_otel_cloudwatch_logs",
  "region": "us-west-2",
  "log_group": "/databricks/pyspark-otel/prod",
  "log_stream": "serverless-notebook",
  "service_name": "customer-serverless",
  "logger_name": "",
  "level": "INFO",
  "validation": "raise"
}' python -m build --wheel
```

The service credential name is not a secret. Do not bake access keys or tokens
into this package.
