# Generated Config Reference

This file is generated from `pyspark_otel.config` dataclasses and `pyproject.toml`.
Run `python scripts/generate_config_reference.py --check docs/generated/config-reference.md` to verify it.

## Config Models

### `DatabricksTables`

Unity Catalog table names for OTLP signal routing.

| Field | Type | Default | Secret |
| --- | --- | --- | --- |
| `traces` | `str` | `''` | no |
| `logs` | `str` | `''` | no |
| `metrics` | `str` | `''` | no |

### `OtelAuthConfig`

Authentication settings passed to the OTel SDK pipeline.

| Field | Type | Default | Secret |
| --- | --- | --- | --- |
| `mode` | `str` | `''` | no |
| `client_id` | `str` | `''` | no |
| `client_secret` | `str` | `''` | yes |
| `token` | `str` | `''` | yes |
| `token_url` | `str` | `''` | no |
| `scopes` | `str` | `''` | no |
| `basic_username` | `str` | `''` | no |
| `basic_password` | `str` | `''` | yes |
| `headers` | `Mapping[str, str]` | `dict()` | yes |

### `OtlpTransportConfig`

OTLP transport options shared across Python exporters.

| Field | Type | Default | Secret |
| --- | --- | --- | --- |
| `compression` | `str` | `''` | no |
| `timeout` | `float \| None` | `None` | no |
| `certificate_file` | `str` | `''` | no |
| `client_key_file` | `str` | `''` | no |
| `client_certificate_file` | `str` | `''` | no |

### `OtlpExporterDestination`

One additional OTLP destination used for fan-out export.

| Field | Type | Default | Secret |
| --- | --- | --- | --- |
| `endpoint` | `str` | `''` | no |
| `protocol` | `str` | `'http/protobuf'` | no |
| `headers` | `Mapping[str, str]` | `dict()` | yes |
| `signals` | `tuple[str, ...]` | `('traces', 'metrics', 'logs')` | no |

### `OtelConfig`

Top-level configuration for pyspark-otel instrumentation.

| Field | Type | Default | Secret |
| --- | --- | --- | --- |
| `endpoint` | `str` | `''` | no |
| `profile` | `str` | `''` | no |
| `protocol` | `str` | `''` | no |
| `service_name` | `str` | `''` | no |
| `headers` | `Mapping[str, str]` | `dict()` | yes |
| `tables` | `DatabricksTables` | `DatabricksTables()` | no |
| `auth` | `OtelAuthConfig` | `OtelAuthConfig()` | no |
| `transport` | `OtlpTransportConfig` | `OtlpTransportConfig()` | no |
| `extra_exporters` | `tuple[OtlpExporterDestination, ...]` | `()` | no |

## Optional Dependencies

| Extra | Packages |
| --- | --- |
| `all` | `databricks-sdk>=0.20`<br>`databricks-zerobus-ingest-sdk>=1.2.0,<2.0`<br>`opentelemetry-exporter-otlp-proto-grpc>=1.20,<2.0` |
| `all-exporters` | `databricks-zerobus-ingest-sdk>=1.2.0,<2.0`<br>`opentelemetry-exporter-otlp-proto-grpc>=1.20,<2.0` |
| `connect` | `databricks-connect>=16.0`<br>`databricks-sdk>=0.20` |
| `databricks` | `databricks-sdk>=0.20` |
| `grpc` | `opentelemetry-exporter-otlp-proto-grpc>=1.20,<2.0` |
| `spark` | `pyspark>=3.5,<5` |
| `zerobus` | `databricks-zerobus-ingest-sdk>=1.2.0,<2.0` |

## Dependency Groups

| Group | Packages |
| --- | --- |
| `databricks` | `pytest>=7.0`<br>`databricks-connect>=16.0`<br>`databricks-labs-pytester>=0.4`<br>`databricks-sdk>=0.20`<br>`opentelemetry-api>=1.20,<2.0`<br>`opentelemetry-sdk>=1.20,<2.0` |
| `integration` | `pytest>=7.0`<br>`pyspark>=3.5,<5`<br>`opentelemetry-api>=1.20,<2.0`<br>`opentelemetry-sdk>=1.20,<2.0` |
| `test` | `pytest>=7.0`<br>`grpcio>=1.50`<br>`opentelemetry-api>=1.20,<2.0`<br>`opentelemetry-sdk>=1.20,<2.0` |
| `tools` | `databricks-sdk>=0.20`<br>`mcp>=1.6,<2.0` |
