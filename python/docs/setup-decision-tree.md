# Setup Decision Tree

This file is native GitHub Markdown. The diagram uses GitHub-supported Mermaid, and the table below is the text fallback.

```mermaid
flowchart TD
  A[Where does the workload run?] --> B{Databricks runtime?}
  B -->|No| OSS[Open-source Spark or local Python]
  B -->|Yes| C{Which Databricks surface?}

  C -->|Serverless notebook or job| SL[Use pyspark-otel wheel and instrument spark]
  C -->|Enforced Serverless base environment| SLA[Attach pyspark-otel plus startup wheel]
  C -->|Classic job or all-purpose cluster| CL{JVM OTel listener installed?}
  C -->|Spark Connect client| SC[Use instrument spark on the client session]
  C -->|Serverless Data Pipeline / Lakeflow| SDP[Use instrument_sdp in pipeline code]
  C -->|Model Serving| MS[Use endpoint telemetry_config plus model helpers]

  CL -->|Yes| CLJ[Python defaults to propagation-only for Spark spans]
  CL -->|No| CLP[Use Python instrumentation for driver actions, or add JVM listener for backend Spark telemetry]

  OSS --> OSSE[Use OtelConfig.for_otel_endpoint or standard OTLP env vars]
  SL --> V[Verify with explain_config, validation, and table query]
  SLA --> V
  SC --> V
  CLJ --> V
  CLP --> V
  SDP --> V
  MS --> V
  OSSE --> V
```

## Runtime Paths

| Runtime | Install | Setup | Verify |
| --- | --- | --- | --- |
| Databricks Serverless notebook/job | Attach `pyspark-otel` wheel or install from package index. | `instrument(spark, destination="catalog.schema")` | `explain_config(...)`, `validation="warn"`, then query `otel_spans`. |
| Enforced Serverless base environment | Attach `pyspark-otel` and `databricks-serverless-otel-startup`. | No workload call required when config is baked or provided by env/Spark conf. | Run `examples/serverless_autostart/serverless_startup_smoke.py`. |
| Spark Connect client | Install `pyspark-otel` where the client code runs. | `instrument(spark, destination="catalog.schema")` | Confirm `runtime_surface` is `spark-connect`. |
| Classic cluster with JVM listener/plugin | Install Python wheel for notebooks/jobs. JVM artifact is configured separately. | `instrument(...)` defaults to propagation-only for backend Spark telemetry. | Confirm `backend_otel_detected=True`. |
| Classic cluster without JVM listener/plugin | Install Python wheel. | `instrument(...)` captures Python-side driver actions. Add JVM listener when backend Spark events are required. | Confirm `create_spans=True` and query spans. |
| Serverless Data Pipeline / Lakeflow | Install Python wheel in pipeline environment. | `instrument_sdp(destination="catalog.schema")` inside the pipeline source. | Query spans named `sdp.*`. |
| Model Serving | Prefer endpoint-owned `telemetry_config` for destination tables. | `instrument_model_serving(...)` in model code. | Emit one prediction and query model-serving spans/logs. |
| Open-source Spark | Install `pyspark-otel` and point it at an OTLP collector. | `instrument(spark, endpoint="http://localhost:4318")` or `OtelConfig.for_otel_endpoint(...)`. | Use collector logs/console exporter first, then backend queries. |

## Default Recommendation

Use this unless you have a reason to specialize:

```python
from pyspark_otel import instrument

instrument(spark, destination="main.otel")
```

Use `console=True` before debugging a backend:

```python
instrument(spark, console=True, signals=("traces",))
spark.sql("SELECT 1").collect()
```
