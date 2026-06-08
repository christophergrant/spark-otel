# databricks-serverless-otel-startup

Companion wheel for Databricks Serverless Python environments that should
automatically run `pyspark_otel.instrument()` for every session.

This package is intentionally separate from `pyspark-otel`:

- `pyspark-otel` stays passive and works across classic, Connect, and Serverless.
- `databricks-serverless-otel-startup` is the opt-in Databricks Serverless
  bootstrap layer.

The wheel installs a top-level `.pth` file:

```text
databricks_serverless_otel_startup.pth
```

That file imports:

```python
import databricks_serverless_otel_startup
```

Importing the module calls:

```python
from pyspark_otel.startup import install

install()
```

`install()` is the higher-level Databricks bootstrap path that:

- instruments an already-visible `spark` session if one exists
- patches loaded builder classes
- registers Databricks private post-import hooks
- registers `SparkContext._add_after_init_hook(...)` when available

Use this wheel only in Databricks Serverless notebook, Python, or Python wheel
task environments. It is not intended for generic Python installs.

Emergency kill switch:

- Set `PYSPARK_OTEL_SERVERLESS_STARTUP_DISABLED=1` to make the startup module
  return immediately without installing hooks.

## Enforced Serverless setup

For a truly automatic Serverless setup, attach both wheels to an enforced base
environment:

- `pyspark-otel`
- `databricks-serverless-otel-startup`

The workload then does not call `instrument()` or any
other OTel setup API. The `.pth` import installs startup hooks before user code
runs.

Destination configuration can be carried by a wrapper wheel or baked into this
startup wheel at build time. The startup module looks for a top-level module
named `databricks_serverless_otel_startup_config` with either:

```python
INSTALL_KWARGS = {
    "destination": "main.otel",
    "service_name": "serverless-workloads",
    "validation": "raise",
}
```

or:

```python
def install_kwargs():
    return {
        "destination": "main.otel",
        "service_name": "serverless-workloads",
    }
```

The module name can be overridden with
`PYSPARK_OTEL_SERVERLESS_STARTUP_CONFIG_MODULE`.

To bake config into this wheel during build, pass a JSON object:

```bash
PYSPARK_OTEL_SERVERLESS_STARTUP_BUILD_CONFIG_JSON='{"destination":"main.otel","validation":"raise"}' \
  python -m build
```

Supported keys are the normal `pyspark_otel.instrument()` startup options,
including `destination`, `signals`, `service_name`, `endpoint`, `create_spans`,
`validation`, `privacy`, `capture_sql_text`, `capture_paths`,
`export_interval_millis`, `sample_rate`, `max_spans_per_session`,
`max_attribute_bytes`, `failure_log_dir`, and `failure_min_level`.

If no baked or wrapper config module exists, configuration still comes from
normal `pyspark-otel` settings:

- `spark.otel.*`
- `PYSPARK_OTEL_DATABRICKS_DESTINATION`
- `OTEL_CATALOG`, `OTEL_SCHEMA`
- `PYSPARK_OTEL_*`
- explicit config passed later in user code
