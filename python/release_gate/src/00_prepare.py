# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Prepare the UC schema and OTLP tables for the serverless release gate."""

from __future__ import annotations

import time

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import emit_json_result, ensure_schema_and_tables, get_spark_session, load_config


spark = get_spark_session(globals())
config = load_config(dbutils=globals().get("dbutils"))
start_time = time.time()
tables = ensure_schema_and_tables(spark, config)

emit_json_result(
    {
        "task": "prepare",
        "catalog": config.catalog,
        "schema": config.schema,
        "release_id": config.release_id,
        "tables": tables,
        "started_at_epoch_seconds": start_time,
    },
    dbutils=globals().get("dbutils"),
)
