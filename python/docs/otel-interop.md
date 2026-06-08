# Generic OTel Interop

`pyspark-otel` should not need vendor-specific client modes. Use standard OTLP and the OpenTelemetry SDK/Collector model, then add Databricks-specific table routing only when the destination is Unity Catalog.

## Standard OTLP Routing

Use the standard OTel environment variables where possible:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="https://otel-collector.example.com:4318"
export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
export OTEL_EXPORTER_OTLP_HEADERS="authorization=Bearer ${TOKEN}"
export OTEL_SERVICE_NAME="spark-etl"
export OTEL_RESOURCE_ATTRIBUTES="deployment.environment=prod,team.name=data-platform"
```

Then:

```python
from pyspark_otel import instrument

instrument(spark)
```

Package-specific `PYSPARK_OTEL_*` variables are available when Spark jobs need to avoid colliding with process-wide OTel settings.

## Signal-Specific Routing

The package resolves standard signal-specific OTLP settings:

```bash
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="https://traces.example.com:4318"
export OTEL_EXPORTER_OTLP_LOGS_ENDPOINT="https://logs.example.com:4318"
export OTEL_EXPORTER_OTLP_METRICS_ENDPOINT="https://metrics.example.com:4318"
export OTEL_EXPORTER_OTLP_TRACES_HEADERS="x-api-key=${TRACE_TOKEN}"
```

Spark conf equivalents are also supported:

```python
spark.conf.set("spark.otel.exporter.otlp.traces.endpoint", "https://traces.example.com:4318")
spark.conf.set("spark.otel.exporter.otlp.traces.headers", "x-api-key=...")
```

Like the OTel SDK, generic HTTP endpoints are expanded to signal paths such as
`/v1/traces`, while signal-specific HTTP endpoints are treated as final URLs.
Include the full path in signal-specific endpoints when your collector expects
it.

## Python API Routing

For explicit code-owned setup:

```python
from pyspark_otel import instrument
from pyspark_otel.config import OtelConfig, OtlpTransportConfig

config = OtelConfig.for_otel_endpoint(
    endpoint="https://otel-collector.example.com:4318",
    protocol="http/protobuf",
    service_name="spark-etl",
    headers={"authorization": "Bearer ..."},
    transport=OtlpTransportConfig(timeout=10, compression="gzip"),
)

instrument(spark, config=config)
```

For gRPC collectors:

```bash
pip install "pyspark-otel[grpc]"
```

```python
instrument(spark, endpoint="grpc://otel-collector.example.com:4317")
```

## Unity Catalog Routing

Use `destination` only when the target is Databricks UC OTLP tables:

```python
instrument(spark, destination="main.otel")
```

This resolves:

```text
main.otel.otel_spans
main.otel.otel_logs
main.otel.otel_metrics
```

For custom table names, use signal-specific table arguments or Spark conf:

```python
from pyspark_otel.config import DatabricksTables, OtelConfig

config = OtelConfig(
    tables=DatabricksTables(
        traces="main.otel.spark_spans",
        logs="main.otel.spark_logs",
        metrics="main.otel.spark_metrics",
    )
)
instrument(spark, config=config)
```

## Fan-Out

To send primary telemetry to Databricks UC and a second OTLP collector:

```python
from pyspark_otel.config import OtelConfig, OtlpExporterDestination

config = OtelConfig.for_unity_catalog(
    "main",
    "otel",
    extra_exporters=[
        OtlpExporterDestination(
            endpoint="https://collector.example.com:4318",
            headers={"authorization": "Bearer ..."},
            signals=("traces", "logs"),
        )
    ],
)

instrument(spark, config=config)
```

Spark conf / env form:

```bash
export PYSPARK_OTEL_DATABRICKS_DESTINATION="main.otel"
export OTEL_EXPORTER_OTLP_FANOUT_ENDPOINT="https://collector.example.com:4318"
export OTEL_EXPORTER_OTLP_FANOUT_HEADERS="authorization=Bearer ${TOKEN}"
export OTEL_EXPORTER_OTLP_FANOUT_SIGNALS="traces,logs"
```

## When You Need Backend-Specific Behavior

Put an OpenTelemetry Collector, Grafana Alloy, or vendor collector between the Spark workload and the backend when you need:

- processors, transforms, or tail sampling
- backend-specific authentication
- retry/queue policy beyond SDK defaults
- multi-destination routing
- vendor-specific enrichment

The Spark client should stay OTLP-focused. Backend-specific behavior belongs in the collector pipeline unless the requirement is truly Spark-runtime-specific.

## Existing OpenTelemetry SDKs

If another library already configured the global OTel providers, `pyspark-otel` logs a warning and direct OpenTelemetry API calls keep using the existing provider. For full custom provider control, configure the OTel SDK yourself and use package APIs that only add Spark context, such as `traced_spark(...)`, UDF helpers, or collector-side routing.
