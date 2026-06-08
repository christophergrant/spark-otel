# Databricks notebook source
# MAGIC %run ./gate_common
# COMMAND ----------

"""Validate the SDP Python instrumentation path with persisted OTLP table markers."""

from __future__ import annotations

import re
import time
from datetime import datetime, timedelta, timezone

try:
    emit_json_result
except NameError:
    import pathlib
    import sys

    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

    from gate_common import (
        assert_sdp_markers_persisted,
        build_gate_otel_config,
        build_markers,
        drop_gate_schema,
        emit_json_result,
        get_spark_session,
        load_config,
    )

import pyspark_otel.sdp.lifecycle as sdp_lifecycle_mod
from pyspark_otel.sdp import instrument_sdp, stop_sdp


def _slug(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", value).strip("_") or "release"


def _iso_at(offset_seconds: int) -> str:
    ts = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _event(
    event_type: str,
    timestamp: str,
    *,
    update_id: str,
    origin_extra=None,
    details=None,
    level=None,
    message=None,
):
    origin = {
        "update_id": update_id,
        "pipeline_id": f"release-gate-pipeline-{_slug(update_id)}",
        "pipeline_name": "pyspark-otel-sdp-python-release-gate",
    }
    if origin_extra:
        origin.update(origin_extra)
    event = {
        "event_type": event_type,
        "timestamp": timestamp,
        "origin": origin,
        "details": details or {},
    }
    if level:
        event["level"] = level
    if message:
        event["message"] = message
    return event


def _sdp_events(*, update_id: str, flow_name: str) -> list[dict]:
    return [
        _event(
            "create_update",
            _iso_at(0),
            update_id=update_id,
            details={"create_update": {"full_refresh": False, "cause": "RELEASE_GATE"}},
        ),
        _event(
            "update_progress",
            _iso_at(1),
            update_id=update_id,
            details={"update_progress": {"state": "RUNNING"}},
        ),
        _event(
            "flow_progress",
            _iso_at(2),
            update_id=update_id,
            origin_extra={"flow_name": flow_name, "flow_id": f"flow-{_slug(update_id)}"},
            details={"flow_progress": {"status": "STARTING", "flow_name": flow_name, "metrics": {}}},
        ),
        _event(
            "flow_progress",
            _iso_at(3),
            update_id=update_id,
            origin_extra={"flow_name": flow_name, "flow_id": f"flow-{_slug(update_id)}"},
            details={
                "flow_progress": {
                    "status": "RUNNING",
                    "flow_name": flow_name,
                    "metrics": {"num_output_rows": 7, "backlog_bytes": 0},
                }
            },
        ),
        _event(
            "flow_progress",
            _iso_at(4),
            update_id=update_id,
            origin_extra={
                "flow_name": flow_name,
                "flow_id": f"flow-{_slug(update_id)}",
                "source_code_location": {"path": "/Workspace/release_gate/sdp_python_validation.py", "line_number": 1},
            },
            details={
                "flow_progress": {
                    "status": "COMPLETED",
                    "flow_name": flow_name,
                    "metrics": {"num_output_rows": 11, "backlog_bytes": 0, "backlog_files": 0},
                    "data_quality": {"dropped_records": 1, "warned_records": 2},
                }
            },
        ),
        _event(
            "update_progress",
            _iso_at(5),
            update_id=update_id,
            details={"update_progress": {"state": "COMPLETED"}},
        ),
    ]


spark = get_spark_session(globals())
config = load_config(dbutils=globals().get("dbutils"))
markers = build_markers(config, "sdp_python")
release_slug = _slug(config.release_id)
update_id = f"sdp-python-{release_slug}"
pipeline_id = f"release-gate-pipeline-{_slug(update_id)}"
flow_name = f"{config.catalog}.{config.schema}.sdp_python_flow_{release_slug}"
start_time = time.time() - 5
otel_config = build_gate_otel_config(spark, config, service_name=markers.service_name)

handle = instrument_sdp(
    config=otel_config,
    instrument_streaming=False,
    heartbeat_interval_s=0,
    max_events_per_update=1000,
)

try:
    handler = getattr(sdp_lifecycle_mod, "_active_handler", None)
    if handler is None:
        raise AssertionError("instrument_sdp did not install an active SDP handler")

    events = _sdp_events(update_id=update_id, flow_name=flow_name)
    for event in events:
        handler.handle_event(event)

    handler.flush()
    persisted = assert_sdp_markers_persisted(
        spark,
        config,
        markers,
        update_id=update_id,
        flow_name=flow_name,
        pipeline_id=pipeline_id,
        start_time_seconds=start_time,
        require_serverless_resource=True,
    )
finally:
    stop_sdp()

if config.cleanup_on_success:
    drop_gate_schema(spark, config)

emit_json_result(
    {
        "task": markers.task_name,
        "release_id": config.release_id,
        "service_name": markers.service_name,
        "update_id": update_id,
        "pipeline_id": pipeline_id,
        "flow_name": flow_name,
        "instrument_endpoint": handle.config.endpoint,
        "pipelines_hook_registered": bool(getattr(sdp_lifecycle_mod, "_hook_registered", False)),
        "persisted": persisted,
        "cleanup_on_success": config.cleanup_on_success,
    },
    dbutils=globals().get("dbutils"),
)
