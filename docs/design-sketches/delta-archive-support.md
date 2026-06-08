# Delta Lake Archival Support — Design Sketch (Protocol V2)

## Problem

Delta tables grow unboundedly over time. The Delta log must be replayed (or checkpointed) across every version, and query planning must consider every active data file. Today there are only two states for data: **active** (in the table) or **deleted** (via VACUUM, gone forever). There is no middle ground.

Users want to keep old data accessible on cloud storage without paying the read-path costs of carrying it in every query plan.

## Core Idea

Introduce an **archive boundary** — a logical cutoff (version or timestamp) below which data files and their log entries are **archived**. Archived data:

- Remains physically on cloud storage (not deleted)
- Is excluded from normal reads, query planning, and log replay
- Can be explicitly queried when requested
- Can be un-archived (boundary moved backward)

**This is a Delta protocol v2 feature.** It requires the `archive` table feature in both the reader and writer feature sets. Readers that do not support the feature will fail with a clean protocol error rather than silently seeing a partial table. Archival state is recorded via protocol-level actions, and archived file sets live in v2 checkpoint sidecars.

---

## Protocol Integration

### Table Feature Registration

Archiving is gated behind a v2 table feature:

```json
{
  "protocol": {
    "minReaderVersion": 3,
    "minWriterVersion": 7,
    "readerFeatures": ["archive"],
    "writerFeatures": ["archive"]
  }
}
```

A reader that does not recognize `archive` will refuse to open the table. This is the critical safety property — no reader ever silently sees only a subset of the data.

### New Actions

Two new action types are added to the Delta log commit schema:

#### `archive`

Committed when data is archived. Establishes or advances the archive boundary.

```json
{
  "archive": {
    "boundaryVersion": 100,
    "boundaryTimestamp": "2025-01-01T00:00:00Z",
    "archivedVersionRange": { "min": 0, "max": 99 },
    "archivedFileCount": 48203,
    "archivedSizeBytes": 1099511627776,
    "schemaAtBoundary": { "type": "struct", "fields": ["..."] }
  }
}
```

#### `unarchive`

Committed when the boundary is moved backward (restoring archived data to active).

```json
{
  "unarchive": {
    "previousBoundaryVersion": 100,
    "newBoundaryVersion": 50,
    "restoredVersionRange": { "min": 50, "max": 99 }
  }
}
```

Both actions participate in normal optimistic concurrency control. Conflicts are resolved by the protocol: concurrent `archive` actions conflict if their boundaries differ (highest boundary wins after retry).

### Table Properties

```
delta.feature.archive = supported
delta.archive.boundaryVersion = 100
delta.archive.boundaryTimestamp = 2025-01-01T00:00:00Z
```

These are visible via `DESCRIBE DETAIL`, `SHOW TBLPROPERTIES`, and `information_schema.table_properties`.

---

## V2 Checkpoint Integration

Delta v2 checkpoints use a **multi-file format**: a top-level checkpoint file plus sidecar Parquet files. Archiving maps naturally onto this structure.

### Checkpoint Layout

```
_delta_log/
  00000100.checkpoint.json           # v2 top-level checkpoint
  _sidecars/
    active-files-<uuid>.parquet      # AddFile actions for active data (version >= boundary)
    archive-files-<uuid>.parquet     # AddFile actions for archived data (version < boundary)
    archive-dvs-<uuid>.parquet       # DeletionVectors for archived files (if any)
```

The v2 top-level checkpoint references sidecars:

```json
{
  "checkpointMetadata": {
    "version": 100,
    "sidecarFiles": [
      {
        "path": "_sidecars/active-files-<uuid>.parquet",
        "tags": { "type": "active" }
      },
      {
        "path": "_sidecars/archive-files-<uuid>.parquet",
        "tags": { "type": "archive" }
      },
      {
        "path": "_sidecars/archive-dvs-<uuid>.parquet",
        "tags": { "type": "archive-dv" }
      }
    ]
  }
}
```

**Normal reads** load only the `active` sidecar. **Archive reads** load both `active` and `archive` sidecars and merge. The reader never needs to touch `_archived/` log JSONs unless doing version-exact time travel below the boundary.

### Archived Log Entries

Log JSON files for versions below the boundary are relocated to:

```
_delta_log/
  _archived/
    00000000.json
    ...
    00000099.json
```

These are only needed for:
- Time travel to a specific version below the boundary
- Change Data Feed reads spanning the boundary
- `DESCRIBE HISTORY` for archived versions

They are **never** loaded for normal snapshot construction.

---

## Storage Layout (Complete)

```
table/
  _delta_log/
    00000100.json                        # first active commit
    00000101.json
    00000100.checkpoint.json             # v2 checkpoint (top-level)
    _sidecars/
      active-files-a1b2c3.parquet        # active AddFiles
      archive-files-d4e5f6.parquet       # archived AddFiles
      archive-dvs-g7h8i9.parquet         # archived DVs
    _last_checkpoint
    _archived/
      00000000.json                      # preserved for time travel / CDF
      ...
      00000099.json
  year=2022/
    file-aaa.parquet                     # archived data (physically present, logically excluded)
  year=2023/
    file-bbb.parquet                     # archived data
  year=2025/
    file-ccc.parquet                     # active data
```

---

## Operations

### Enable Archiving

```sql
ALTER TABLE delta.`/path/to/table`
  SET TBLPROPERTIES ('delta.feature.archive' = 'supported');
```

This upgrades the protocol to `minReaderVersion=3, minWriterVersion=7` with the `archive` feature if not already present. **This is a one-way operation** — the table cannot be downgraded to a protocol that omits the feature while archived data exists.

### Archive

```sql
ALTER TABLE delta.`/path/to/table`
  ARCHIVE BEFORE VERSION 100;

-- or by timestamp
ALTER TABLE delta.`/path/to/table`
  ARCHIVE BEFORE TIMESTAMP '2025-01-01';
```

What happens:
1. Resolve timestamp to version if needed.
2. Compute the set of `AddFile` actions live at `version - 1` — these become the archive file set.
3. Write a v2 checkpoint at the boundary with separate `active` and `archive` sidecars.
4. Relocate log JSONs `[0, boundary)` to `_delta_log/_archived/`.
5. Commit an `archive` action to the log.
6. Update table properties (`delta.archive.boundaryVersion`, etc.).

This is an atomic metadata operation — no data files are moved or copied.

### Read (Normal)

```sql
SELECT * FROM delta.`/path/to/table`
WHERE year = '2025';
```

Reader behavior:
1. Load v2 checkpoint. Read only the `active` sidecar.
2. Replay log JSONs from boundary onward.
3. Snapshot contains only active `AddFile` actions.
4. Archived files are invisible. Query plans are smaller.

### Read (With Archive)

```sql
SELECT * FROM delta.`/path/to/table`
OPTION ('delta.includeArchive' = 'true')
WHERE year = '2022';
```

Or via DataFrame API:

```python
spark.read.format("delta") \
    .option("includeArchive", "true") \
    .load("/path/to/table") \
    .filter("year = '2022'")
```

Reader behavior:
1. Load v2 checkpoint. Read both `active` and `archive` sidecars.
2. Merge file sets. Apply partition pruning (only `year=2022` archive files scanned).
3. Reconcile schema if archived data has an older schema (same as time travel).

### Time Travel into Archive

```sql
SELECT * FROM delta.`/path/to/table` VERSION AS OF 50;
```

If version 50 < boundary, the reader loads log entries from `_delta_log/_archived/` and reconstructs the snapshot at that version. No special syntax — the protocol knows where to find archived log entries.

### Un-archive (Restore)

```sql
ALTER TABLE delta.`/path/to/table`
  UNARCHIVE TO VERSION 50;
```

1. Move log JSONs `[50, old_boundary)` from `_archived/` back to `_delta_log/`.
2. Rewrite v2 checkpoint: archived sidecar shrinks, active sidecar grows.
3. Commit `unarchive` action to the log.
4. Update table properties.

### Describe

```sql
DESCRIBE ARCHIVE delta.`/path/to/table`;
```

Returns: boundary version/timestamp, archived file count, total size, partition value ranges, schema at boundary.

---

## Conflict Resolution

Archive operations participate in Delta's optimistic concurrency control:

| Concurrent operations | Resolution |
|---|---|
| `archive(100)` vs `archive(200)` | Conflict. Retry: higher boundary wins (200). The losing writer re-runs with the new boundary as the base. |
| `archive(100)` vs `INSERT` at version 101 | No conflict. The insert is above the boundary. |
| `archive(100)` vs `UPDATE` touching archived files | Conflict. The update must complete first; archive retries against the new state. |
| `archive(100)` vs `unarchive(50)` | Conflict. Cannot simultaneously advance and retreat. User must resolve. |
| `archive(100)` vs `OPTIMIZE` on active files | No conflict. Optimize only touches active sidecars. |

These rules follow from the existing Delta conflict detection — `archive` actions conflict with any action that modifies files in the archived version range.

---

## Interaction With Existing Features

| Feature | Behavior |
|---|---|
| **VACUUM** | Only considers active files. Archived files are excluded from the retention check. `VACUUM ARCHIVE RETAIN 0 HOURS` added as a separate command to permanently delete archived data files. |
| **OPTIMIZE / ZORDER** | Active files only. |
| **Liquid Clustering** | Active files only. Archived data retains its original layout. |
| **Schema evolution** | Archived data retains old schema. Archive reads reconcile schemas (same mechanism as time travel). |
| **Partition pruning** | Works on archive reads — the archive sidecar contains partition values. |
| **Change Data Feed** | CDF reads spanning the boundary load archived log entries from `_archived/`. |
| **Deletion Vectors** | DVs for archived files are stored in a dedicated archive sidecar. |
| **RESTORE** | `RESTORE VERSION AS OF X` where X < boundary implicitly un-archives to version X. |
| **Column Mapping** | Archived sidecars use the column mapping at the time of archiving. Reads reconcile via column IDs (same as time travel). |
| **Row Tracking** | Row IDs in archived sidecars are preserved. Cross-boundary row tracking works when both sidecars are loaded. |

---

## Read Path (Snapshot Construction)

```
Normal path (today, v2 checkpoint):
  1. Read _last_checkpoint
  2. Load v2 checkpoint top-level + all sidecars
  3. Replay subsequent log JSONs
  4. Produce Snapshot (all AddFiles from all sidecars)

Archival path:
  1. Read _last_checkpoint
  2. Load v2 checkpoint top-level
  3. If 'archive' feature in protocol AND includeArchive=false:
     → Load only 'active' tagged sidecars
  4. If includeArchive=true:
     → Load 'active' + 'archive' tagged sidecars, merge
  5. Replay log JSONs >= boundaryVersion
  6. Produce Snapshot

Error path (reader does not support 'archive' feature):
  1. Read protocol action
  2. See 'archive' in readerFeatures, not in supported set
  3. Throw UnsupportedTableFeatureException
     → "Table requires reader feature 'archive' which is not supported by this version"
```

---

## Cost Model

| Dimension | Before Archive | After Archive |
|---|---|---|
| Log replay entries | 10,000 versions | 500 versions |
| Checkpoint sidecar loaded | 500 MB (all files) | 50 MB (active sidecar only) |
| File listing (query plan) | 48,000 files | 5,000 files |
| Storage cost | Same | Same (no data moved) |
| Query latency (active) | Slower | Faster |
| Query latency (archive) | N/A | Slightly slower (two sidecars) |
| Protocol compatibility | Any reader | Requires v2 reader with `archive` feature |

---

## Open Questions

1. **Partition-aligned archiving.** Should `ARCHIVE WHERE year <= '2023'` be supported as sugar over version-based archiving? This is more intuitive but requires resolving which versions are "fully contained" within those partitions.

2. **Incremental archiving.** When the boundary advances from 100 to 200, the archive sidecar must be rewritten (merged with files from versions 100-199). Should this support incremental sidecar segments to avoid rewriting a large archive sidecar each time?

3. **Access control.** Should archived data require elevated permissions? UC could gate `includeArchive=true` reads behind a separate privilege (`ARCHIVE_READ`).

4. **Streaming.** Structured Streaming sources starting from version 0 should transparently read from `_archived/`. The `startingVersion` option already implies "give me everything from that version forward."

5. **Coordinated commits.** With managed commits (coordinated commits feature), how does the commit owner handle `archive` actions? The owner needs to know not to conflict-check against archived versions.

6. **UniForm / Iceberg interop.** When UniForm generates Iceberg metadata, should archived files appear in the Iceberg snapshot? If not, Iceberg readers see only active data (consistent). If yes, Iceberg readers need their own archive-awareness.
