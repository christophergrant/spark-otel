# TLA+ Formal Specifications

Formal models of concurrency, lifecycle, and coordination in otel-spark-listener.

## Spec Inventory

| Spec | Origin | What it models | Key invariants |
|------|--------|----------------|----------------|
| **SpanLifecycle** | claude (fixed) | Job/stage span create/end under concurrent Spark events | NoDoubleEnd, ParentConsistency, NoOrphanedSpans |
| **ShutdownOrdering** | claude (fixed) | 6-component shutdown sequencing with dual triggers | FlushBeforeClose, NoExportAfterClose, EventualShutdown |
| **ExecutorSpanTransfer** | claude | Executor→driver RPC span transfer with bounded buffer | BoundedMemory, DropAccounting, NoSpanDuplication |
| **PythonLifecycle** | **merged** | Thread-safe instrument() with Classic/Connect session state | MutualExclusion, AtMostOnePatch, ConnectOwnership |
| **JvmListenerLifecycle** | codex | Listener init, bounded queue dispatch, flush-after-AppEnd | QueueBound, FlushRequiresRequest, CrashedIsTerminal |
| **PythonSdpBuffer** | codex | SDP bounded per-update buffering with LRU eviction | PendingIsBounded, EmittedUpdatesAreCleared |
| **CompletedStageCache** | **new** | Dual-index bounded cache for completed stage contexts | CacheBounded, LatestConsistent, NoActiveInCache |
| **LateBindTraceContext** | **new** | rebindSqlSpan() race with concurrent endSqlSpan() | NoDoubleEnd, AtMostOneRebind, NoLostSpans |
| **JobTrackingEviction** | **new** | Hypothetical bounded jobSpans with stall-aware eviction | MapBounded, EndedJobsClean |

## Coverage Matrix

| Component | Lifecycle | Concurrency | Shutdown | Bounded resources |
|-----------|:---------:|:-----------:|:--------:|:-----------------:|
| SpanManager (job/stage) | SpanLifecycle | SpanLifecycle | ShutdownOrdering | CompletedStageCache |
| SpanManager (SQL rebind) | — | LateBindTraceContext | — | — |
| SpanManager (job tracking) | — | — | — | JobTrackingEviction |
| OtelEventProcessor | JvmListenerLifecycle | JvmListenerLifecycle | ShutdownOrdering | JvmListenerLifecycle |
| RpcSpanExporter + DriverSpanReceiver | — | ExecutorSpanTransfer | — | ExecutorSpanTransfer |
| Python auto.py + connect.py | PythonLifecycle | PythonLifecycle | — | — |
| Python sdp.py | PythonSdpBuffer | — | — | PythonSdpBuffer |
| HostMetricsPlugin | — | — | ShutdownOrdering | — |
| OTel SDK / Exporter | — | — | ShutdownOrdering | — |

## Running TLC

Download `tla2tools.jar` from [the TLA+ releases](https://github.com/tlaplus/tlaplus/releases).

```bash
# Run a single spec
java -cp tla2tools.jar tlc2.TLC tlaplus/SpanLifecycle.tla -config tlaplus/SpanLifecycle.cfg -workers 4

# Run all specs
for spec in tlaplus/*.tla; do
  cfg="${spec%.tla}.cfg"
  [ -f "$cfg" ] || continue
  echo "=== $(basename $spec) ==="
  java -cp tla2tools.jar tlc2.TLC "$spec" -config "$cfg" -workers 4
done
```

Each spec should complete in under 5 minutes with < 10M states. Expected state counts:

| Spec | Est. states | Est. time |
|------|------------|-----------|
| SpanLifecycle | ~500K (2 jobs × 2 stages) | < 1 min |
| ShutdownOrdering | ~50K | < 10 sec |
| ExecutorSpanTransfer | ~1M (2 executors × 2 spans) | < 1 min |
| PythonLifecycle | ~5K (3 threads) | < 5 sec |
| JvmListenerLifecycle | ~10K | < 5 sec |
| PythonSdpBuffer | ~2K | < 5 sec |
| CompletedStageCache | ~50K (3 stages × 2 attempts) | < 30 sec |
| LateBindTraceContext | ~1K (1 execution × 2 jobs) | < 5 sec |
| JobTrackingEviction | ~5K (3 jobs) | < 5 sec |

## Directory Structure

```
tlaplus/
├── README.md              ← this file
├── assessment.md          ← unified risk assessment
├── claude/                ← original claude assessment + specs (archived)
├── codex/                 ← original codex assessment + specs (archived)
├── *.tla                  ← unified specs (carry-forward, merged, or new)
└── *.cfg                  ← TLC configurations
```

## Fixes Applied to Original Specs

- **SpanLifecycle**: Added `handlerEndCount` variable that tracks only real handler ends (not duplicate events). The `NoDoubleEnd` invariant now checks `handlerEndCount` instead of `endedCount`, avoiding a false conflict where duplicate Spark events incorrectly violated the invariant.

- **ShutdownOrdering**: Changed `exportAttempts` from unbounded `Nat` to bounded `0..5` with a `CONSTRAINT` in the `.cfg`. TLC cannot enumerate unbounded natural numbers.

- **ExecutorSpanTransfer**: Reduced constants from the original suggestions (3 executors × 3 spans → 2 × 2) for tractable state space while still exercising the core protocol.
