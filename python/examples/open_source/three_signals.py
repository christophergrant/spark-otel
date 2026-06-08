"""Open-source Spark example using an explicit generic OTLP endpoint."""

from __future__ import annotations

import logging
import os
import time

from opentelemetry import metrics
from pyspark.sql import SparkSession

from pyspark_otel.auto import instrument, uninstrument
from pyspark_otel.config import OtelAuthConfig, OtelConfig, OtlpTransportConfig
from pyspark_otel.context import traced_spark
from pyspark_otel.validation import validate_config


def _parse_otlp_headers(raw: str) -> dict[str, str]:
    headers: dict[str, str] = {}
    for part in raw.split(","):
        clean = part.strip()
        if not clean or "=" not in clean:
            continue
        key, value = clean.split("=", 1)
        key = key.strip()
        if key:
            headers[key] = value.strip()
    return headers


def _otel_config() -> OtelConfig:
    return OtelConfig.for_otel_endpoint(
        endpoint=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"),
        protocol=os.getenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf"),
        service_name=os.getenv("OTEL_SERVICE_NAME", "pyspark-otel-open-source"),
        headers=_parse_otlp_headers(os.getenv("OTEL_EXPORTER_OTLP_HEADERS", "")),
        auth=OtelAuthConfig(mode="none"),
        transport=OtlpTransportConfig(
            compression=os.getenv("OTEL_EXPORTER_OTLP_COMPRESSION", ""),
            certificate_file=os.getenv("OTEL_EXPORTER_OTLP_CERTIFICATE", ""),
            client_certificate_file=os.getenv("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", ""),
            client_key_file=os.getenv("OTEL_EXPORTER_OTLP_CLIENT_KEY", ""),
        ),
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger("otel.demo.open_source")

    spark = (
        SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[*]"))
        .appName(os.getenv("SPARK_APP_NAME", "pyspark-otel-open-source"))
        .getOrCreate()
    )

    config = _otel_config()
    if os.getenv("PYSPARK_OTEL_VALIDATE_CONFIG", "").lower() in {"1", "true", "yes"}:
        result = validate_config(spark, config=config)
        assert result.ok, result

    instrument(spark, config=config)
    meter = metrics.get_meter("otel.demo.open_source")
    row_counter = meter.create_counter("demo.open_source.rows", unit="1")

    try:
        with traced_spark(spark, "demo.open_source.query"):
            row_count = spark.range(10000).where("id % 3 = 0").count()
            logger.info("open source spark pulse", extra={"rows": row_count})
            row_counter.add(row_count)
        time.sleep(2)
    finally:
        uninstrument(spark)
        spark.stop()


if __name__ == "__main__":
    main()
