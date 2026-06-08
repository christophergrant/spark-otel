# OpenTelemetry Java Fork Patches

This directory contains patches and custom modules applied on top of the
upstream [opentelemetry-java](https://github.com/open-telemetry/opentelemetry-java)
repository.

## Upstream pinning

| Field   | Value                                      |
|---------|--------------------------------------------|
| Repo    | https://github.com/open-telemetry/opentelemetry-java.git |
| Commit  | `a4e17712ddb9ccc413e92f09df1cd1c2c86b9618` |
| Version | 1.61.0                                     |

## What is modified

### Tracked-file patches (`0001-add-zerobus-component-ids.patch`)

Adds `OTLP_ZEROBUS_*` component IDs to the OTel SDK so the Zerobus streaming
exporter integrates with the standard exporter metrics infrastructure:

- `sdk/common/.../StandardComponentId.java` — new enum values
- `exporters/common/.../LegacyExporterMetrics.java` — switch-case coverage
- `settings.gradle.kts` — registers the Zerobus exporter Gradle module

### New modules (`modules/`)

| Module | Description |
|--------|-------------|
| `exporters/otlp/zerobus/` | OTel exporter that bridges the OTLP export API to Zerobus streaming |

The Zerobus ingest SDK itself (`com.databricks:zerobus-ingest-sdk:1.0.0`) is
pulled from Maven Central as a normal dependency — it is NOT vendored here.

## Reproducing the build

Run `scripts/bootstrap-jvm.sh` from the repo root. It will:

1. Clone the upstream repo at the pinned commit
2. Apply the patch
3. Copy the bridge exporter module into the checkout
4. Build all JARs via Gradle
