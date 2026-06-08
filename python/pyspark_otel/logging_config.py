"""Configure log level for the pyspark_otel logger hierarchy."""

import logging
import os

_VALID_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}


def configure_logging(level: str | None = None) -> None:
    """Set the log level on the ``pyspark_otel`` logger hierarchy.

    Resolution order:
    1. *level* argument (e.g. from ``spark.otel.python.log.level``)
    2. ``PYSPARK_OTEL_LOG_LEVEL`` environment variable
    3. Falls back to ``WARNING``
    """
    if level is None:
        level = os.environ.get("PYSPARK_OTEL_LOG_LEVEL")
    if level is None:
        level = "WARNING"

    level = level.upper()
    if level not in _VALID_LEVELS:
        level = "WARNING"

    resolved = getattr(logging, level)
    logging.getLogger("pyspark.otel").setLevel(resolved)
