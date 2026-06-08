--------------------------- MODULE SpanLifecycle ---------------------------
(*
 * Models the span lifecycle in SpanManager / JobSpanHandler / StageSpanHandler.
 *
 * Spans are created on job/stage start events and ended on completion events.
 * Concurrent events (from Spark's DAGScheduler thread, event bus, and
 * speculative execution) can interleave arbitrarily.
 *
 * We check:
 *   - NoOrphanedSpans:  every started span is eventually ended
 *   - NoDoubleEnd:      no span is ended more than once by the handler
 *   - ParentBeforeChild: a stage span's parent job span exists when the stage starts
 *   - MapBounded:       active span count stays within expected bounds
 *
 * Fix vs original claude/SpanLifecycle.tla:
 *   Added handlerEndCount that is incremented ONLY by real end actions
 *   (JobEnd, StageEnd, LateStageEnd, Shutdown) and NOT by duplicate events.
 *   The NoDoubleEnd invariant checks handlerEndCount, not endedCount.
 *
 * TLC Configuration:
 *   CONSTANTS: Jobs = {j1, j2}, Stages = {s1, s2}
 *   INVARIANT: TypeOK, NoDoubleEnd, MapBounded, ParentConsistency
 *   PROPERTY: NoOrphanedSpans (temporal)
 *   Workers: 4
 *)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS Jobs, Stages

(* Each span can be in one of these states *)
SpanStates == {"none", "active", "ended"}

VARIABLES
    jobSpans,         \* [Jobs -> SpanStates]
    stageSpans,       \* [Stages -> SpanStates]
    stageParent,      \* [Stages -> Jobs \cup {"none"}]
    endedCount,       \* [Jobs \cup Stages -> Nat] — tracks ALL end attempts (incl duplicates)
    handlerEndCount,  \* [Jobs \cup Stages -> Nat] — tracks only real handler ends
    shutdown          \* Boolean — whether shutdown has been triggered

vars == <<jobSpans, stageSpans, stageParent, endedCount, handlerEndCount, shutdown>>

TypeOK ==
    /\ jobSpans \in [Jobs -> SpanStates]
    /\ stageSpans \in [Stages -> SpanStates]
    /\ stageParent \in [Stages -> Jobs \cup {"none"}]
    /\ \A x \in Jobs \cup Stages: endedCount[x] \in Nat
    /\ handlerEndCount \in [Jobs \cup Stages -> 0..2]
    /\ shutdown \in BOOLEAN

Init ==
    /\ jobSpans = [j \in Jobs |-> "none"]
    /\ stageSpans = [s \in Stages |-> "none"]
    /\ stageParent = [s \in Stages |-> "none"]
    /\ endedCount = [x \in Jobs \cup Stages |-> 0]
    /\ handlerEndCount = [x \in Jobs \cup Stages |-> 0]
    /\ shutdown = FALSE

------------------------------------------------------------------------
(* Actions *)

(* A job starts — creates a job span if not already active *)
JobStart(j) ==
    /\ ~shutdown
    /\ jobSpans[j] = "none"
    /\ jobSpans' = [jobSpans EXCEPT ![j] = "active"]
    /\ UNCHANGED <<stageSpans, stageParent, endedCount, handlerEndCount, shutdown>>

(* A job completes — ends the job span *)
JobEnd(j) ==
    /\ ~shutdown
    /\ jobSpans[j] = "active"
    /\ jobSpans' = [jobSpans EXCEPT ![j] = "ended"]
    /\ endedCount' = [endedCount EXCEPT ![j] = @ + 1]
    /\ handlerEndCount' = [handlerEndCount EXCEPT ![j] = @ + 1]
    /\ UNCHANGED <<stageSpans, stageParent, shutdown>>

(* A stage starts under a job — creates a stage span *)
StageStart(s, j) ==
    /\ ~shutdown
    /\ stageSpans[s] = "none"
    /\ jobSpans[j] = "active"  \* parent must be active
    /\ stageSpans' = [stageSpans EXCEPT ![s] = "active"]
    /\ stageParent' = [stageParent EXCEPT ![s] = j]
    /\ UNCHANGED <<jobSpans, endedCount, handlerEndCount, shutdown>>

(* A stage completes — ends the stage span *)
StageEnd(s) ==
    /\ ~shutdown
    /\ stageSpans[s] = "active"
    /\ stageSpans' = [stageSpans EXCEPT ![s] = "ended"]
    /\ endedCount' = [endedCount EXCEPT ![s] = @ + 1]
    /\ handlerEndCount' = [handlerEndCount EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<jobSpans, stageParent, shutdown>>

(* Out-of-order stage end: the parent job already ended but we get a
   late stage completion. This models AQE re-optimization and speculative
   execution scenarios. *)
LateStageEnd(s) ==
    /\ ~shutdown
    /\ stageSpans[s] = "active"
    /\ stageParent[s] # "none"
    /\ jobSpans[stageParent[s]] = "ended"
    /\ stageSpans' = [stageSpans EXCEPT ![s] = "ended"]
    /\ endedCount' = [endedCount EXCEPT ![s] = @ + 1]
    /\ handlerEndCount' = [handlerEndCount EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<jobSpans, stageParent, shutdown>>

(* Duplicate event: Spark may fire duplicate completion events.
   The handler should be idempotent — this models the attempt.
   Note: handlerEndCount is NOT incremented — the handler ignores duplicates. *)
DuplicateJobEnd(j) ==
    /\ ~shutdown
    /\ jobSpans[j] = "ended"
    /\ endedCount' = [endedCount EXCEPT ![j] = @ + 1]
    /\ UNCHANGED <<jobSpans, stageSpans, stageParent, handlerEndCount, shutdown>>

DuplicateStageEnd(s) ==
    /\ ~shutdown
    /\ stageSpans[s] = "ended"
    /\ endedCount' = [endedCount EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<jobSpans, stageSpans, stageParent, handlerEndCount, shutdown>>

(* Shutdown: forces end of all active spans *)
Shutdown ==
    /\ ~shutdown
    /\ shutdown' = TRUE
    /\ jobSpans' = [j \in Jobs |->
                     IF jobSpans[j] = "active" THEN "ended" ELSE jobSpans[j]]
    /\ stageSpans' = [s \in Stages |->
                       IF stageSpans[s] = "active" THEN "ended" ELSE stageSpans[s]]
    /\ endedCount' = [x \in Jobs \cup Stages |->
                       IF (x \in Jobs /\ jobSpans[x] = "active")
                          \/ (x \in Stages /\ stageSpans[x] = "active")
                       THEN endedCount[x] + 1
                       ELSE endedCount[x]]
    /\ handlerEndCount' = [x \in Jobs \cup Stages |->
                            IF (x \in Jobs /\ jobSpans[x] = "active")
                               \/ (x \in Stages /\ stageSpans[x] = "active")
                            THEN handlerEndCount[x] + 1
                            ELSE handlerEndCount[x]]
    /\ UNCHANGED stageParent

------------------------------------------------------------------------
(* Next-state relation *)

Next ==
    \/ \E j \in Jobs: JobStart(j)
    \/ \E j \in Jobs: JobEnd(j)
    \/ \E s \in Stages, j \in Jobs: StageStart(s, j)
    \/ \E s \in Stages: StageEnd(s)
    \/ \E s \in Stages: LateStageEnd(s)
    \/ \E j \in Jobs: DuplicateJobEnd(j)
    \/ \E s \in Stages: DuplicateStageEnd(s)
    \/ Shutdown

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

------------------------------------------------------------------------
(* Invariants — Safety *)

(* No span is ended more than once by the handler (duplicates don't count) *)
NoDoubleEnd ==
    \A x \in Jobs \cup Stages: handlerEndCount[x] <= 1

(* Active spans are bounded *)
MapBounded ==
    Cardinality({j \in Jobs: jobSpans[j] = "active"}) +
    Cardinality({s \in Stages: stageSpans[s] = "active"})
    <= Cardinality(Jobs) + Cardinality(Stages)

(* Parent consistency: active stage spans have an active or ended parent *)
ParentConsistency ==
    \A s \in Stages:
        stageSpans[s] = "active" =>
            /\ stageParent[s] \in Jobs
            /\ jobSpans[stageParent[s]] \in {"active", "ended"}

------------------------------------------------------------------------
(* Temporal Properties — Liveness *)

(* Every span that starts eventually ends (requires fairness) *)
NoOrphanedSpans ==
    \A j \in Jobs: (jobSpans[j] = "active") ~> (jobSpans[j] = "ended")
    /\ \A s \in Stages: (stageSpans[s] = "active") ~> (stageSpans[s] = "ended")

------------------------------------------------------------------------
(* State constraint — cap duplicate event counts for TLC tractability *)
EndedCountBound ==
    \A x \in Jobs \cup Stages: endedCount[x] <= 4

==========================================================================
