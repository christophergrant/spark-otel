"""SDP pipeline instrumentation entrypoints."""

from pyspark_otel.sdp.lifecycle import instrument_sdp, stop_sdp

__all__ = ["instrument_sdp", "stop_sdp"]
