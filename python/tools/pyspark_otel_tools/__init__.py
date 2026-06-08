"""Repo-local tools that consume telemetry emitted by :mod:`pyspark_otel`.

These modules are intentionally outside the runtime SDK package. They may
depend on Databricks SQL, Grafana, MCP, or filesystem sinks, while
``pyspark_otel`` stays focused on instrumentation and OTLP export.
"""

__all__: list[str] = []
