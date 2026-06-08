# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate direct CloudWatch OTLP log export from Databricks Serverless."""

from __future__ import annotations

import logging
import time

try:
    build_markers
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import build_markers, build_runtime_probe, emit_json_result, get_spark_session, load_config

from pyspark_otel.cloudwatch import (
    boto3_session_from_service_credential,
    configure_cloudwatch_log_export,
    ensure_cloudwatch_log_destination,
    unconfigure_cloudwatch_log_export,
    wait_for_cloudwatch_log_event,
)

spark = get_spark_session(globals())
config = load_config(dbutils=globals().get("dbutils"))
markers = build_markers(config, "cloudwatch_logs")

if not config.cloudwatch_service_credential:
    raise ValueError("cloudwatch_service_credential is required for the CloudWatch release gate")

start_time_millis = int(time.time() * 1000) - 5000
boto3_session = boto3_session_from_service_credential(
    config.cloudwatch_service_credential,
    region=config.cloudwatch_region,
    dbutils=globals().get("dbutils"),
)
logs_client = boto3_session.client("logs", region_name=config.cloudwatch_region)
ensure_cloudwatch_log_destination(
    logs_client,
    log_group=config.cloudwatch_log_group,
    log_stream=config.cloudwatch_log_stream,
)

handle = configure_cloudwatch_log_export(
    spark,
    service_credential=config.cloudwatch_service_credential,
    region=config.cloudwatch_region,
    log_group=config.cloudwatch_log_group,
    log_stream=config.cloudwatch_log_stream,
    service_name=markers.service_name,
    logger_name=markers.logger_name,
    level=logging.INFO,
    validation="raise",
    boto3_session=boto3_session,
)

try:
    logging.getLogger(markers.logger_name).warning(markers.log_message)
    handle.force_flush(timeout_millis=10000)
    event = wait_for_cloudwatch_log_event(
        logs_client,
        log_group=config.cloudwatch_log_group,
        log_stream=config.cloudwatch_log_stream,
        marker=markers.log_message,
        start_time_millis=start_time_millis,
        timeout_seconds=config.verify_timeout_seconds,
        poll_seconds=config.verify_poll_seconds,
    )
finally:
    unconfigure_cloudwatch_log_export()

emit_json_result(
    {
        "task": markers.task_name,
        "release_id": config.release_id,
        "service_name": markers.service_name,
        "cloudwatch_region": config.cloudwatch_region,
        "cloudwatch_log_group": config.cloudwatch_log_group,
        "cloudwatch_log_stream": config.cloudwatch_log_stream,
        "cloudwatch_service_credential": config.cloudwatch_service_credential,
        "cloudwatch_event_id": event.get("eventId"),
        "cloudwatch_event_timestamp": event.get("timestamp"),
        "endpoint": handle.endpoint,
        "runtime_probe": build_runtime_probe(spark, dbutils=globals().get("dbutils")),
    },
    dbutils=globals().get("dbutils"),
)
