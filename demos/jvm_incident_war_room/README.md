# JVM Incident War Room

Use this story when the audience needs the Spark execution hierarchy that
Python alone cannot see.

## What It Proves

- SQL -> job -> stage -> task spans
- Task-level shuffle, spill, and GC attributes
- Correlated driver and framework logs
- Host metrics from classic clusters
- JVM diagnostics such as thread dumps and heap histograms

## Run It

Build the listener JAR, upload it with [scripts/install-databricks.sh](../../scripts/install-databricks.sh),
and follow the JVM listener setup in [README.md](../../README.md).
