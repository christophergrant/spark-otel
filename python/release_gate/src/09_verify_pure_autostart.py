# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Verify the pure-autostart workload from a separate Serverless task."""

from __future__ import annotations

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import (
        _non_empty_expr,
        _resource_attr_expr,
        _variant_attr_expr,
        drop_gate_schema,
        emit_json_result,
        get_spark_session,
        load_config,
        sql_literal,
        wait_for_count,
    )


spark = get_spark_session(globals())
config = load_config(dbutils=globals().get("dbutils"))
service_name = config.service_name("pure_autostart")

trace_ids_present = f"{_non_empty_expr('trace_id')} AND {_non_empty_expr('span_id')}"
sql_text_expr = _variant_attr_expr("attributes", "db.query.text")
serverless_expr = _resource_attr_expr("databricks.compute.type")
operation_expr = _variant_attr_expr("`sum`.attributes", "spark.operation")

def _counts_for_task(task_name: str) -> dict[str, int]:
    log_message = f"release gate {task_name} log {config.release_id}"
    sql_marker = f"release gate {task_name} sql {config.release_id}"
    return {
        "sql_spans": wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=service_name,
            predicate_sql=(
                "name = 'spark.sql' "
                f"AND {trace_ids_present} "
                f"AND {sql_text_expr} LIKE {sql_literal('%' + sql_marker + '%')}"
            ),
            start_time_seconds=None,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{task_name} Spark SQL span",
        ),
        "serverless_resource_spans": wait_for_count(
            spark,
            table=config.full_table_name("traces"),
            service_name=service_name,
            predicate_sql=(
                "name = 'spark.sql' "
                f"AND {trace_ids_present} "
                f"AND {serverless_expr} = 'serverless' "
                f"AND {sql_text_expr} LIKE {sql_literal('%' + sql_marker + '%')}"
            ),
            start_time_seconds=None,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{task_name} serverless resource span",
        ),
        "logs": wait_for_count(
            spark,
            table=config.full_table_name("logs"),
            service_name=service_name,
            predicate_sql=f"CAST(body AS STRING) LIKE {sql_literal('%' + log_message + '%')}",
            start_time_seconds=None,
            timeout_seconds=config.verify_timeout_seconds,
            poll_seconds=config.verify_poll_seconds,
            description=f"{task_name} Python log",
        ),
    }


counts = {
    "notebook": _counts_for_task("pure_autostart"),
    "script": _counts_for_task("pure_autostart_script"),
    "wheel": _counts_for_task("pure_autostart_wheel"),
    "automatic_operation_metrics": wait_for_count(
        spark,
        table=config.full_table_name("metrics"),
        service_name=service_name,
        predicate_sql=(
            "name = 'spark.client.operation.count' "
            "AND `sum`.value >= 1 "
            f"AND {operation_expr} IN ('sql', 'collect')"
        ),
        start_time_seconds=None,
        timeout_seconds=config.verify_timeout_seconds,
        poll_seconds=config.verify_poll_seconds,
        description="pure-autostart automatic operation metric",
    ),
}

if config.cleanup_on_success:
    drop_gate_schema(spark, config)

emit_json_result(
    {
        "task": "pure_autostart_verify",
        "release_id": config.release_id,
        "service_name": service_name,
        "tables": {
            "traces": config.full_table_name("traces"),
            "logs": config.full_table_name("logs"),
            "metrics": config.full_table_name("metrics"),
        },
        "counts": counts,
    },
    dbutils=globals().get("dbutils"),
)
