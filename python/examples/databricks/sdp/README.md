# Serverless SDP Producer

[`serverless_sdp.py`](serverless_sdp.py) is a minimal Serverless SDP / Lakeflow
pipeline source that writes telemetry to the shared Databricks demo tables.

Configure the pipeline with:

```text
spark.otel.demo.catalog=main
spark.otel.demo.schema=otel
spark.otel.demo.sdp.service_name=otel-demo-serverless-sdp
```

The pipeline environment must include the `pyspark-otel` wheel. Use
[`pipeline.json.example`](pipeline.json.example) as a CLI/API starting point.
