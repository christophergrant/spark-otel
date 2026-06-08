# Open Source OTLP Endpoint Examples

These examples target open-source Spark and generic OpenTelemetry collectors.
They do not use Databricks Unity Catalog tables, workspace auth, `dbutils`, or
Databricks-specific endpoint discovery.

## Configure an OTLP endpoint

HTTP/protobuf collector:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_SERVICE_NAME=pyspark-otel-open-source
```

gRPC collector:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=grpc://localhost:4317
export OTEL_EXPORTER_OTLP_PROTOCOL=grpc
export OTEL_SERVICE_NAME=pyspark-otel-open-source
```

Optional headers and transport:

```bash
export OTEL_EXPORTER_OTLP_HEADERS='x-api-key=example,x-tenant=demo'
export OTEL_EXPORTER_OTLP_COMPRESSION=gzip
export OTEL_EXPORTER_OTLP_CERTIFICATE=/path/to/ca.pem
export OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE=/path/to/client.pem
export OTEL_EXPORTER_OTLP_CLIENT_KEY=/path/to/client.key
```

## Run

From `python/`:

```bash
uv run --group integration python examples/open_source/three_signals.py
```

The sample creates a local Spark session, configures traces, logs, and metrics
with `OtelConfig.for_otel_endpoint(...)`, runs a small Spark job, and flushes
the providers before exit.
