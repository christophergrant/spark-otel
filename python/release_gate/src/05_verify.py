# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Final persisted-telemetry assertions for the serverless release gate."""

from __future__ import annotations

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import (
        assert_markers_persisted,
        build_markers,
        drop_gate_schema,
        emit_json_result,
        get_spark_session,
        load_config,
        scalar_count,
    )


spark = get_spark_session(globals())
config = load_config(dbutils=globals().get("dbutils"))
results = {}

for task_name in ("manual_export", "autostart", "udf_propagation"):
    markers = build_markers(config, task_name)
    results[task_name] = assert_markers_persisted(
        spark,
        config,
        markers,
        start_time_seconds=None,
        require_serverless_resource=True,
        require_job_metadata=True,
    )

manual_markers = build_markers(config, "manual_export")
results["trace_row_total"] = scalar_count(
    spark,
    table=config.full_table_name("traces"),
    service_name=manual_markers.service_name,
    predicate_sql="1 = 1",
)

if config.cleanup_on_success:
    drop_gate_schema(spark, config)

emit_json_result(
    {
        "task": "verify",
        "release_id": config.release_id,
        "cleanup_on_success": config.cleanup_on_success,
        "results": results,
    },
    dbutils=globals().get("dbutils"),
)
