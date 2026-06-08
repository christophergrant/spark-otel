# Simple Workload Examples

Pick the snippet that matches the workload. These are intentionally small:
configure export, run one workload action, and flush or stop only when needed.

Use your own Unity Catalog destination:

```python
DESTINATION = "main.otel"
```

## Databricks Notebook

```python
from pyspark_otel.auto import instrument

instrument(spark, destination=DESTINATION, service_name="notebook-demo")

spark.sql("SELECT 1 AS value").collect()
```

## Databricks Notebook Console

Use this when you want stdout JSONL output without Databricks UC table or OTLP
collector routing. Add `destination=DESTINATION` if you want stdout and normal
UC/OTLP export at the same time:

```python
from pyspark_otel.auto import instrument

instrument(spark, console=True, signals=("traces",))

spark.sql("SELECT 1 AS value").collect()
```

## Databricks Job

```python
from pyspark_otel.auto import instrument, uninstrument

instrument(
    spark,
    destination=DESTINATION,
    service_name="job-demo",
    validation="raise",
)

try:
    spark.sql("SELECT current_timestamp() AS ran_at").collect()
finally:
    uninstrument(spark)
```

## Serverless / Spark Connect

```python
from pyspark_otel.auto import instrument

instrument(spark, destination=DESTINATION, service_name="serverless-demo")

spark.range(10).count()
```

`instrument()` detects Connect sessions and installs the Connect interceptor.
No JVM listener is required.

## Structured Streaming

Use this on runtimes with `StreamingQueryListener` support.
This demo runs for about five seconds.

```python
from pyspark_otel.streaming import instrument_streaming, uninstrument_streaming

instrument_streaming(spark, destination=DESTINATION, service_name="streaming-demo")

query = (
    spark.readStream.format("rate").option("rowsPerSecond", 1).load()
    .writeStream.format("memory").queryName("otel_demo_rate").outputMode("append")
    .start()
)

try:
    query.awaitTermination(5)
finally:
    query.stop()
    uninstrument_streaming(spark)
```

## SDP / Lakeflow Pipeline

Use this inside the pipeline notebook/source file.

```python
from pyspark import pipelines as dp
from pyspark_otel.sdp import instrument_sdp

instrument_sdp(CATALOG, SCHEMA, service_name="sdp-demo", instrument_streaming=False)


@dp.table(name="otel_demo_events")
def otel_demo_events():
    return spark.createDataFrame([(1, "ok")], ["id", "status"])
```

## Model Serving

Prefer endpoint-level `telemetry_config` for the OTLP destination. The model
code only needs to create correlated prediction telemetry.

```python
from pyspark_otel.model_serving import instrument_model_serving, traced_model_serving_predict

otel = instrument_model_serving(service_name="model-serving-demo")


def predict(model_input):
    with traced_model_serving_predict(otel, model_input) as (features, span):
        span.set_attribute("model.input.type", type(features).__name__)
        otel.log("prediction received", event_name="model.predict")
        return features
```

## Open-Source Spark

```python
from pyspark.sql import SparkSession
from pyspark_otel.auto import instrument
from pyspark_otel.config import OtelConfig

spark = SparkSession.builder.appName("oss-otel-demo").getOrCreate()

config = OtelConfig.for_otel_endpoint(
    endpoint="http://localhost:4318",
    service_name="oss-spark-demo",
)

instrument(spark, config=config, create_tables=False)
spark.sql("SELECT 1 AS value").collect()
```

## Verify

On Databricks table routing, the default tables are:

```text
<catalog>.<schema>.otel_spans
<catalog>.<schema>.otel_logs
<catalog>.<schema>.otel_metrics
```

Start with spans:

```sql
SELECT time, name, trace_id, status_code
FROM main.otel.otel_spans
ORDER BY time DESC
LIMIT 20;
```
