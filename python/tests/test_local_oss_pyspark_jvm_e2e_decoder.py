"""Unit coverage for the local OSS PySpark + JVM e2e OTLP decoder."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_MODULE_PATH = Path(__file__).with_name("test_local_oss_pyspark_jvm_e2e.py")
_SPEC = importlib.util.spec_from_file_location("local_oss_pyspark_jvm_e2e", _MODULE_PATH)
assert _SPEC is not None and _SPEC.loader is not None
_MODULE = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = _MODULE
_SPEC.loader.exec_module(_MODULE)

MetricPoint = _MODULE.MetricPoint
OtlpMetrics = _MODULE.OtlpMetrics


def test_histogram_max_by_stage_prefers_later_plateau_point_count():
    metrics = OtlpMetrics(
        [
            MetricPoint(
                "spark.task.jvm_gc_time",
                "histogram",
                {"spark.stage.id": "3", "spark.stage.attempt.id": "0"},
                count=2,
                sum=7.0,
            ),
            MetricPoint(
                "spark.task.jvm_gc_time",
                "histogram",
                {"spark.stage.id": "3", "spark.stage.attempt.id": "0"},
                count=4,
                sum=7.0,
            ),
        ]
    )

    point = metrics.histogram_max_by_stage("spark.task.jvm_gc_time")[(3, 0)]

    assert point.count == 4
    assert point.rounded_sum == 7
