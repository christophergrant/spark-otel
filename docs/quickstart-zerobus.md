# spark-otel: Quick Start (ZeroBus)

Instrument a Databricks cluster with the spark-otel JAR using the native ZeroBus streaming exporter. Telemetry lands directly in Unity Catalog tables — no external collector needed.

---

## 1. Upload artifacts to a UC Volume

Place the JAR and init script in a UC Volume:

```
/Volumes/<catalog>/<schema>/spark-otel/
  ├── otel-spark-listener-assembly.jar
  └── install-databricks.sh
```

## 2. Configure the cluster

**Init Scripts** — add the init script path:

```
/Volumes/<catalog>/<schema>/spark-otel/install-databricks.sh
```

The init script handles everything automatically:
- Copies the JAR to the classpath
- Registers `OtelSparkListener` and `OtelQueryExecutionListener` via HOCON config injection

**Spark config** — paste this block, replacing the 3 values marked with `<…>`:

```
spark.otel.databricks.destination            <catalog>.<schema>
spark.otel.exporter.zerobus.server.endpoint  <zerobus-server-endpoint>
spark.otel.auth.client.id                    <service-principal-client-id>
spark.otel.auth.client.secret                {{secrets/<scope>/<secret-key>}}
```

That's it — 4 lines, no listener class names to remember. The exporter connector (`streaming_grpc`) is inferred from the ZeroBus endpoint, and the workspace URL is derived automatically from the Databricks environment.

| Replace | With |
|---|---|
| `<catalog>.<schema>` | Your UC destination (tables `otel_spans`, `otel_logs`, `otel_metrics` are auto-created) |
| `<zerobus-server-endpoint>` | ZeroBus gRPC endpoint for your region |
| `<service-principal-client-id>` + secret | OAuth SP credentials — use `{{secrets/scope/key}}` for the secret |

Restart the cluster. Telemetry starts flowing immediately.

---

## How it works

The init script writes a HOCON config file to `/databricks/driver/conf/spark-otel-listeners.conf`:

```hocon
[driver] {
  "spark.extraListeners" = "com.databrickslabs.otel.spark.OtelSparkListener"
  "spark.sql.queryExecutionListeners" = "com.databrickslabs.otel.spark.OtelQueryExecutionListener"
}
```

Files in `/databricks/driver/conf/*.conf` are merged into the final Spark config **after** the runtime writes `spark-defaults.conf`, so the listener registration survives the overwrite. This means you never need to set `spark.extraListeners` or `spark.sql.queryExecutionListeners` manually.

---

## What you get

| Signal | Table | Source |
|---|---|---|
| **Traces** — SQL queries, jobs, stages with parent-child hierarchy | `otel_spans` | `OtelSparkListener` |
| **Logs** — query execution events, task-level metrics, catalog DDL | `otel_logs` | `OtelQueryExecutionListener` + task plugin |
| **Metrics** — host CPU, memory, disk, network (opt-in) | `otel_metrics` | Host metrics plugin |

Every span includes a `spark.sql.ui.url` attribute linking directly to the Spark UI execution plan.

---

## Query: Top spilling queries with Spark UI links

```sql
WITH spill AS (
  SELECT trace_id,
         SUM(CAST(variant_get(attributes, '$["spark.task.disk_bytes_spilled"]',  'BIGINT') AS BIGINT)) AS total_disk_spill,
         SUM(CAST(variant_get(attributes, '$["spark.task.memory_bytes_spilled"]', 'BIGINT') AS BIGINT)) AS total_mem_spill,
         COUNT(*) AS tasks_with_spill
  FROM <catalog>.<schema>.otel_logs
  WHERE date >= current_date() - INTERVAL 7 DAY
    AND variant_get(attributes, '$["spark.task.id"]', 'STRING') IS NOT NULL
    AND COALESCE(CAST(variant_get(attributes, '$["spark.task.disk_bytes_spilled"]', 'BIGINT') AS BIGINT), 0) > 0
  GROUP BY trace_id
)
SELECT variant_get(s.attributes, '$["spark.sql.description"]', 'STRING')  AS query,
       variant_get(s.attributes, '$["spark.sql.ui.url"]', 'STRING')       AS spark_ui_link,
       ROUND(sp.total_disk_spill / 1024 / 1024, 1)                       AS disk_spill_mb,
       sp.tasks_with_spill,
       ROUND((s.end_time_unix_nano - s.start_time_unix_nano) / 1e6, 0)   AS duration_ms,
       s.time
FROM <catalog>.<schema>.otel_spans s
JOIN spill sp ON s.trace_id = sp.trace_id
WHERE s.date >= current_date() - INTERVAL 7 DAY
  AND s.name LIKE 'sql.query%'
ORDER BY sp.total_disk_spill DESC
LIMIT 50;
```

Each row is a query that spilled to disk. **spark_ui_link** takes you straight to the SQL execution plan. Queries at the top are your best candidates for optimization (repartitioning, broadcast joins, or cluster upsizing).

---

## Query: Slowest queries by duration

```sql
SELECT name,
       variant_get(attributes, '$["spark.sql.description"]', 'STRING')  AS query,
       variant_get(attributes, '$["spark.sql.ui.url"]', 'STRING')       AS spark_ui_link,
       ROUND((end_time_unix_nano - start_time_unix_nano) / 1e9, 1)     AS duration_sec,
       status.code                                                      AS status,
       time
FROM <catalog>.<schema>.otel_spans
WHERE date >= current_date() - INTERVAL 7 DAY
  AND name LIKE 'sql.query%'
ORDER BY (end_time_unix_nano - start_time_unix_nano) DESC
LIMIT 25;
```

---

## Optional: Per-table config

If you need non-default table names, set them explicitly instead of `spark.otel.databricks.destination`:

```
spark.otel.databricks.traces.table   my_catalog.my_schema.custom_spans
spark.otel.databricks.logs.table     my_catalog.my_schema.custom_logs
spark.otel.databricks.metrics.table  my_catalog.my_schema.custom_metrics
```

Explicit table keys take precedence over the destination shorthand.
