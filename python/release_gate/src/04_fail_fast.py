# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate fail-fast behavior for broken OTLP endpoint configuration."""

from __future__ import annotations

import io
import logging
import time

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import emit_json_result, get_spark_session, load_config

from pyspark_otel.auto import instrument, uninstrument
from pyspark_otel.config import OtelAuthConfig, OtelConfig, OtelConfigError

spark = get_spark_session(globals())


class _CaptureHandler(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.buffer = io.StringIO()

    def emit(self, record) -> None:
        self.buffer.write(self.format(record) + "\n")

    def text(self) -> str:
        return self.buffer.getvalue()


def _require(condition: object, message: str) -> None:
    if not condition:
        raise AssertionError(message)


config = load_config(dbutils=globals().get("dbutils"))
secret = f"release-gate-secret-{config.release_id}"
handler = _CaptureHandler()
logger = logging.getLogger("pyspark.otel")
logger.setLevel(logging.DEBUG)
logger.addHandler(handler)

bad_config = OtelConfig.for_otel_endpoint(
    endpoint="http://127.0.0.1:1",
    service_name=f"pyspark-otel-release-gate-fail-fast-{config.release_id}",
    auth=OtelAuthConfig(
        mode="basic",
        basic_username="release-gate",
        basic_password=secret,
    ),
)

start_time = time.monotonic()
captured_error = ""

try:
    try:
        instrument(spark, config=bad_config, validation="raise")
    except OtelConfigError as exc:
        captured_error = str(exc)
    else:
        raise AssertionError("instrument(validation='raise') unexpectedly succeeded with a broken endpoint")

    elapsed_seconds = time.monotonic() - start_time
    _require(
        elapsed_seconds <= config.fail_fast_max_seconds,
        f"fail-fast validation took {elapsed_seconds:.2f}s, "
        f"expected <= {config.fail_fast_max_seconds:.2f}s",
    )

    captured_logs = handler.text()
    combined_text = f"{captured_error}\n{captured_logs}"
    _require(secret not in combined_text, "captured output leaked the configured secret")
    _require("127.0.0.1:1" in captured_error, "expected endpoint failure details were not surfaced")
finally:
    logger.removeHandler(handler)
    uninstrument(spark)

emit_json_result(
    {
        "task": "fail_fast",
        "release_id": config.release_id,
        "captured_error": captured_error,
        "captured_log_bytes": len(handler.text().encode("utf-8")),
        "elapsed_seconds": round(time.monotonic() - start_time, 3),
    },
    dbutils=globals().get("dbutils"),
)
