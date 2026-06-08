"""Sampling and task-level span limiting for UDF tracing."""

from __future__ import annotations

import logging
import random
import threading
from typing import Any

from pyspark_otel._udf_context import _conf_or_env, _parse_bool, _parse_float, _parse_int, _safe_int

logger = logging.getLogger("pyspark.otel.udf")

_RNG = random.Random()
_COUNTER_LOCK = threading.Lock()
_TASK_SPAN_COUNTS: dict[str, int] = {}
_TASK_WARNED: set[str] = set()
_MAX_TRACKED_TASKS = 4096

_DEFAULT_TRACE_ENABLED = True
_DEFAULT_SCALAR_SAMPLE_RATE = 0.01
_DEFAULT_BATCH_SAMPLE_RATE = 1.0
_DEFAULT_MAX_SPANS_PER_TASK = 1000
_DEFAULT_ROOT_ON_MISSING_PARENT = False
_DEFAULT_RECORD_BATCH_SIZE = True

def _resolve_trace_enabled(tc: Any) -> bool:
    value = _conf_or_env(
        tc,
        "spark.otel.udf.trace.enabled",
        "PYSPARK_OTEL_UDF_TRACE_ENABLED",
    )
    return _parse_bool(value, _DEFAULT_TRACE_ENABLED)


def _default_sample_rate(udf_type: str) -> float:
    return _DEFAULT_SCALAR_SAMPLE_RATE if udf_type == "scalar" else _DEFAULT_BATCH_SAMPLE_RATE


def _resolve_sample_rate(tc: Any, sample_rate: float | None, udf_type: str) -> float:
    if sample_rate is not None:
        if sample_rate < 0.0:
            return 0.0
        if sample_rate > 1.0:
            return 1.0
        return float(sample_rate)
    value = _conf_or_env(
        tc,
        "spark.otel.udf.trace.sample.rate",
        "PYSPARK_OTEL_UDF_TRACE_SAMPLE_RATE",
    )
    return _parse_float(value, _default_sample_rate(udf_type))


def _resolve_max_spans_per_task(tc: Any, max_spans_per_task: int | None) -> int:
    if max_spans_per_task is not None:
        return max(0, int(max_spans_per_task))
    value = _conf_or_env(
        tc,
        "spark.otel.udf.trace.max.spans.per.task",
        "PYSPARK_OTEL_UDF_TRACE_MAX_SPANS_PER_TASK",
    )
    return _parse_int(value, _DEFAULT_MAX_SPANS_PER_TASK)


def _resolve_root_on_missing_parent(tc: Any, root_on_missing_parent: bool | None) -> bool:
    if root_on_missing_parent is not None:
        return bool(root_on_missing_parent)
    value = _conf_or_env(
        tc,
        "spark.otel.udf.trace.root.on.missing_parent",
        "PYSPARK_OTEL_UDF_TRACE_ROOT_ON_MISSING_PARENT",
    )
    return _parse_bool(value, _DEFAULT_ROOT_ON_MISSING_PARENT)


def _resolve_record_batch_size(tc: Any) -> bool:
    value = _conf_or_env(
        tc,
        "spark.otel.udf.trace.record.batch.size",
        "PYSPARK_OTEL_UDF_TRACE_RECORD_BATCH_SIZE",
    )
    return _parse_bool(value, _DEFAULT_RECORD_BATCH_SIZE)


def _task_key_for_limit(tc: Any) -> str:
    task_attempt_id = _safe_int(getattr(tc, "taskAttemptId", lambda: None)()) if tc else None
    if task_attempt_id is not None:
        return f"task_attempt:{task_attempt_id}"

    stage_id = _safe_int(getattr(tc, "stageId", lambda: None)()) if tc else None
    partition_id = _safe_int(getattr(tc, "partitionId", lambda: None)()) if tc else None
    attempt_number = _safe_int(getattr(tc, "attemptNumber", lambda: None)()) if tc else None
    if stage_id is not None or partition_id is not None or attempt_number is not None:
        return f"stage:{stage_id}:partition:{partition_id}:attempt:{attempt_number}"

    return f"thread:{threading.get_ident()}"


def _reserve_span_slot(task_key: str, max_spans_per_task: int) -> bool:
    if max_spans_per_task <= 0:
        return False

    with _COUNTER_LOCK:
        if len(_TASK_SPAN_COUNTS) > _MAX_TRACKED_TASKS:
            # Evict oldest half instead of clearing everything, so active tasks
            # keep their counts and we don't lose limit enforcement mid-stage.
            to_remove = list(_TASK_SPAN_COUNTS.keys())[: _MAX_TRACKED_TASKS // 2]
            for k in to_remove:
                _TASK_SPAN_COUNTS.pop(k, None)
                _TASK_WARNED.discard(k)

        current = _TASK_SPAN_COUNTS.get(task_key, 0)
        if current >= max_spans_per_task:
            if task_key not in _TASK_WARNED:
                _TASK_WARNED.add(task_key)
                logger.warning(
                    "UDF tracing span limit reached for %s (max=%s); dropping additional UDF spans",
                    task_key,
                    max_spans_per_task,
                )
            return False

        _TASK_SPAN_COUNTS[task_key] = current + 1
        return True


def _should_sample(rate: float) -> bool:
    if rate >= 1.0:
        return True
    if rate <= 0.0:
        return False
    return _RNG.random() < rate


def _safe_len(value: Any) -> int | None:
    if value is None:
        return None
    try:
        num_rows = getattr(value, "num_rows")
    except Exception:
        num_rows = None
    if num_rows is not None:
        try:
            return int(num_rows)
        except Exception:
            pass
    if isinstance(value, (str, bytes, bytearray, dict)):
        return None
    try:
        return len(value)
    except Exception:
        return None


def _infer_batch_size(args: tuple[Any, ...]) -> int | None:
    for arg in args:
        size = _safe_len(arg)
        if size is not None:
            return size
    return None
