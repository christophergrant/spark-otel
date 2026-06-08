-------------------------- MODULE ShutdownOrdering --------------------------
(*
 * Models the shutdown sequencing of the otel-spark-listener.
 *
 * Components and their shutdown order:
 *   1. OtelEventProcessor stops accepting events (shuttingDown = true)
 *   2. SpanManager flushes all active spans
 *   3. HostMetricsRecorder stops collection and flushes final snapshot
 *   4. OTel SDK forceFlush() drains exporters
 *   5. OTel SDK shutdown() closes providers
 *   6. Exporters close connections
 *
 * Shutdown can be triggered by:
 *   - onApplicationEnd (normal)
 *   - JVM shutdown hook (abnormal)
 *   - Both concurrently (race)
 *
 * Fix vs original claude/ShutdownOrdering.tla:
 *   exportAttempts is now bounded (0..MaxExportAttempts) so TLC can
 *   enumerate the state space. The .cfg adds a CONSTRAINT for this.
 *
 * We check:
 *   - FlushBeforeClose:     spans are flushed before SDK shuts down
 *   - NoExportAfterClose:   no export attempt after exporter is closed
 *   - EventualShutdown:     system reaches terminal state
 *   - IdempotentShutdown:   concurrent shutdown triggers converge
 *
 * TLC Configuration:
 *   INVARIANT: TypeOK, FlushBeforeClose, NoExportAfterClose
 *   PROPERTY: EventualShutdown
 *   Workers: 2
 *)

EXTENDS Integers, TLC

VARIABLES
    eventProcessor,   \* "running" | "draining" | "stopped"
    spanManager,      \* "active" | "flushing" | "flushed"
    hostMetrics,      \* "collecting" | "flushing" | "stopped"
    otelSdk,          \* "running" | "flushing" | "shutdown"
    exporter,         \* "open" | "closed"
    bufferedSpans,    \* Nat — spans waiting to be exported
    exportAttempts,   \* Nat — exports attempted after exporter close (should be 0)
    shutdownSources   \* SUBSET {"appEnd", "hook"} — which triggers have fired

vars == <<eventProcessor, spanManager, hostMetrics, otelSdk, exporter,
          bufferedSpans, exportAttempts, shutdownSources>>

TypeOK ==
    /\ eventProcessor \in {"running", "draining", "stopped"}
    /\ spanManager \in {"active", "flushing", "flushed"}
    /\ hostMetrics \in {"collecting", "flushing", "stopped"}
    /\ otelSdk \in {"running", "flushing", "shutdown"}
    /\ exporter \in {"open", "closed"}
    /\ bufferedSpans \in 0..10
    /\ exportAttempts \in 0..5
    /\ shutdownSources \subseteq {"appEnd", "hook"}

Init ==
    /\ eventProcessor = "running"
    /\ spanManager = "active"
    /\ hostMetrics = "collecting"
    /\ otelSdk = "running"
    /\ exporter = "open"
    /\ bufferedSpans = 0
    /\ exportAttempts = 0
    /\ shutdownSources = {}

------------------------------------------------------------------------
(* Normal operation: events arrive and create buffered spans *)

AcceptEvent ==
    /\ eventProcessor = "running"
    /\ bufferedSpans < 10
    /\ bufferedSpans' = bufferedSpans + 1
    /\ UNCHANGED <<eventProcessor, spanManager, hostMetrics, otelSdk,
                    exporter, exportAttempts, shutdownSources>>

(* Normal export: SDK exports buffered spans through open exporter *)
ExportSpans ==
    /\ otelSdk = "running"
    /\ exporter = "open"
    /\ bufferedSpans > 0
    /\ bufferedSpans' = bufferedSpans - 1
    /\ UNCHANGED <<eventProcessor, spanManager, hostMetrics, otelSdk,
                    exporter, exportAttempts, shutdownSources>>

(* Bug scenario: export attempted after exporter closed *)
ExportAfterClose ==
    /\ exporter = "closed"
    /\ bufferedSpans > 0
    /\ exportAttempts < 5
    /\ exportAttempts' = exportAttempts + 1
    /\ UNCHANGED <<eventProcessor, spanManager, hostMetrics, otelSdk,
                    exporter, bufferedSpans, shutdownSources>>

------------------------------------------------------------------------
(* Shutdown sequence *)

(* Trigger: onApplicationEnd *)
TriggerAppEnd ==
    /\ "appEnd" \notin shutdownSources
    /\ shutdownSources' = shutdownSources \cup {"appEnd"}
    /\ eventProcessor' = IF eventProcessor = "running" THEN "draining" ELSE eventProcessor
    /\ UNCHANGED <<spanManager, hostMetrics, otelSdk, exporter,
                    bufferedSpans, exportAttempts>>

(* Trigger: JVM shutdown hook *)
TriggerHook ==
    /\ "hook" \notin shutdownSources
    /\ shutdownSources' = shutdownSources \cup {"hook"}
    /\ eventProcessor' = IF eventProcessor = "running" THEN "draining" ELSE eventProcessor
    /\ UNCHANGED <<spanManager, hostMetrics, otelSdk, exporter,
                    bufferedSpans, exportAttempts>>

(* Step: EventProcessor finishes draining *)
StopEventProcessor ==
    /\ eventProcessor = "draining"
    /\ eventProcessor' = "stopped"
    /\ UNCHANGED <<spanManager, hostMetrics, otelSdk, exporter,
                    bufferedSpans, exportAttempts, shutdownSources>>

(* Step: SpanManager flushes active spans *)
FlushSpanManager ==
    /\ eventProcessor = "stopped"  \* must stop accepting first
    /\ spanManager = "active"
    /\ spanManager' = "flushing"
    /\ UNCHANGED <<eventProcessor, hostMetrics, otelSdk, exporter,
                    bufferedSpans, exportAttempts, shutdownSources>>

CompleteSpanFlush ==
    /\ spanManager = "flushing"
    /\ spanManager' = "flushed"
    /\ UNCHANGED <<eventProcessor, hostMetrics, otelSdk, exporter,
                    bufferedSpans, exportAttempts, shutdownSources>>

(* Step: HostMetrics flushes and stops *)
FlushHostMetrics ==
    /\ eventProcessor = "stopped"
    /\ hostMetrics = "collecting"
    /\ hostMetrics' = "flushing"
    /\ UNCHANGED <<eventProcessor, spanManager, otelSdk, exporter,
                    bufferedSpans, exportAttempts, shutdownSources>>

StopHostMetrics ==
    /\ hostMetrics = "flushing"
    /\ hostMetrics' = "stopped"
    /\ UNCHANGED <<eventProcessor, spanManager, otelSdk, exporter,
                    bufferedSpans, exportAttempts, shutdownSources>>

(* Step: OTel SDK forceFlush — drains remaining buffered spans *)
FlushSdk ==
    /\ spanManager = "flushed"
    /\ hostMetrics = "stopped"
    /\ otelSdk = "running"
    /\ otelSdk' = "flushing"
    /\ UNCHANGED <<eventProcessor, spanManager, hostMetrics, exporter,
                    bufferedSpans, exportAttempts, shutdownSources>>

CompleteSdkFlush ==
    /\ otelSdk = "flushing"
    /\ exporter = "open"
    /\ bufferedSpans' = 0  \* flush drains all
    /\ otelSdk' = "shutdown"
    /\ UNCHANGED <<eventProcessor, spanManager, hostMetrics, exporter,
                    exportAttempts, shutdownSources>>

(* Step: Close exporter — must happen after SDK shutdown *)
CloseExporter ==
    /\ otelSdk = "shutdown"
    /\ exporter = "open"
    /\ exporter' = "closed"
    /\ UNCHANGED <<eventProcessor, spanManager, hostMetrics, otelSdk,
                    bufferedSpans, exportAttempts, shutdownSources>>

------------------------------------------------------------------------
Next ==
    \/ AcceptEvent
    \/ ExportSpans
    \/ ExportAfterClose
    \/ TriggerAppEnd
    \/ TriggerHook
    \/ StopEventProcessor
    \/ FlushSpanManager
    \/ CompleteSpanFlush
    \/ FlushHostMetrics
    \/ StopHostMetrics
    \/ FlushSdk
    \/ CompleteSdkFlush
    \/ CloseExporter

(* Base spec: weak fairness on all actions ensures progress *)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

(* Liveness spec: also requires at least one shutdown trigger eventually fires.
   Without this, the system can loop on AcceptEvent/ExportSpans forever. *)
LiveSpec == Spec /\ SF_vars(TriggerAppEnd)

------------------------------------------------------------------------
(* Invariants — Safety *)

(* Spans must be flushed before SDK shuts down *)
FlushBeforeClose ==
    otelSdk = "shutdown" => spanManager = "flushed"

(* No export should succeed after exporter is closed *)
NoExportAfterClose ==
    exportAttempts = 0

------------------------------------------------------------------------
(* Temporal — Liveness *)

(* System eventually fully shuts down *)
EventualShutdown ==
    <>(exporter = "closed" /\ otelSdk = "shutdown" /\ bufferedSpans = 0)

(* Idempotency: both triggers firing leads to same terminal state *)
IdempotentShutdown ==
    (shutdownSources = {"appEnd", "hook"}) ~>
        (exporter = "closed" /\ otelSdk = "shutdown")

------------------------------------------------------------------------
(* State constraint — cap exportAttempts for TLC tractability *)

ExportAttemptsBound ==
    exportAttempts <= 5

==========================================================================
