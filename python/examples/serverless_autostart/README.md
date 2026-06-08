# Serverless startup package

The original `sitecustomize.py` example is no longer the recommended pattern.

Use the real companion package in:

- [`../../packages/databricks_serverless_startup/`](../../packages/databricks_serverless_startup/)

That package installs a top-level `.pth` file and calls
`pyspark_otel.startup.install()`, which is the Databricks-specific startup path
that worked in live Serverless validation.

Smoke notebook:

- [`serverless_startup_smoke.py`](serverless_startup_smoke.py)

Run it in a Databricks Serverless notebook or notebook task to confirm:

- whether the startup wheel loaded
- whether `PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED=1` is active
- whether instrumentation is currently installed
