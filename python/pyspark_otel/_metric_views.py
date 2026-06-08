"""Metric view defaults shared by Python metric exporters."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

_SDK_SELF_METRIC_PATTERN = "otel.sdk.*"


def resolve_metric_views(metric_views: Sequence[Any] | None = None) -> tuple[Any, ...]:
    """Return explicit metric views or the pyspark-otel default views."""
    if metric_views is not None:
        return tuple(metric_views)

    from opentelemetry.sdk.metrics.view import DropAggregation, View

    return (View(instrument_name=_SDK_SELF_METRIC_PATTERN, aggregation=DropAggregation()),)
