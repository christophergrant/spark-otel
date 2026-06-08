# SDP Pipeline Status

Use this story for `instrument_sdp()` and Databricks SDP / DLT / Lakeflow
pipelines.

## What It Proves

- `instrument_sdp()` reconstructs traces from pipeline update and flow events.
- `instrument_streaming()` can run beside the SDP hook in the same pipeline notebook.
- `DataFrame.observe()` output survives into exported progress logs.
- Recent logs and metrics are rich enough to drive a simple status dashboard.

## Assets

- [run_demo.py](run_demo.py)
- [dashboard_queries.sql](dashboard_queries.sql)
- [upstream_pipeline.py.tmpl](templates/upstream_pipeline.py.tmpl)
- [downstream_pipeline.py.tmpl](templates/downstream_pipeline.py.tmpl)

For the broader Databricks example bundle, see
[python/examples/databricks](../../python/examples/databricks).
