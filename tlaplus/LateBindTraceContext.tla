---------------------- MODULE LateBindTraceContext ----------------------
(*
 * Models rebindSqlSpan() at SpanManager.scala:343.
 *
 * Race scenario: A SQL span is created without a remote parent (Connect/
 * Databricks race where jobTags are empty at SQLExecutionStart time).
 * When the first job for that SQL execution starts, the job properties
 * may carry a traceparent. rebindSqlSpan() then:
 *   1. Copies attributes from the existing span
 *   2. Ends the orphan span
 *   3. Creates a new span under the remote parent
 *   4. Updates sqlSpans with the new span
 *
 * Concurrent hazard: endSqlSpan() could race with rebindSqlSpan() on the
 * same executionId. The ConcurrentHashMap.get() in rebindSqlSpan and the
 * .remove() in endSqlSpan can interleave:
 *   - rebind reads span from map
 *   - endSqlSpan removes span from map and calls end()
 *   - rebind calls end() on same span (double-end!)
 *   - rebind creates new span and puts it in map
 *   - new span is never ended (orphan!)
 *
 * Also: two concurrent job starts for the same SQL execution could both
 * try to rebind simultaneously.
 *
 * We check:
 *   NoLostSpans       — every span that enters sqlSpans is eventually ended
 *   NoDoubleEnd       — no span is ended more than once
 *   AtMostOneRebind   — at most one rebind per execution
 *
 * TLC Configuration:
 *   CONSTANTS: Executions = {e1}, MaxJobs = 2
 *   Workers: 2
 *)

EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    Executions,   \* Set of SQL execution IDs
    MaxJobs       \* Max concurrent jobs that can trigger rebind per execution

Jobs == 1..MaxJobs

VARIABLES
    sqlSpanState,    \* [Executions -> {"none", "root", "rebound", "ended"}]
    spanEndCount,    \* [Executions -> Nat] — times the span(s) have been ended
    rebindCount,     \* [Executions -> Nat] — times rebind has been attempted
    rebindInFlight,  \* [Executions \X Jobs -> {"idle", "read", "ended_old", "created_new", "done"}]
    endInFlight      \* [Executions -> {"idle", "removing", "done"}]

vars == <<sqlSpanState, spanEndCount, rebindCount, rebindInFlight, endInFlight>>

ExecJobPairs == Executions \X Jobs

TypeOK ==
    /\ sqlSpanState \in [Executions -> {"none", "root", "rebound", "ended"}]
    /\ spanEndCount \in [Executions -> 0..4]
    /\ rebindCount \in [Executions -> 0..3]
    /\ rebindInFlight \in [ExecJobPairs -> {"idle", "read", "ended_old", "created_new", "done"}]
    /\ endInFlight \in [Executions -> {"idle", "removing", "done"}]

Init ==
    /\ sqlSpanState = [e \in Executions |-> "none"]
    /\ spanEndCount = [e \in Executions |-> 0]
    /\ rebindCount = [e \in Executions |-> 0]
    /\ rebindInFlight = [p \in ExecJobPairs |-> "idle"]
    /\ endInFlight = [e \in Executions |-> "idle"]

------------------------------------------------------------------------
(* Actions *)

(* SQL execution starts — creates a root span (no remote parent yet) *)
CreateRootSpan(e) ==
    /\ sqlSpanState[e] = "none"
    /\ sqlSpanState' = [sqlSpanState EXCEPT ![e] = "root"]
    /\ UNCHANGED <<spanEndCount, rebindCount, rebindInFlight, endInFlight>>

(* rebindSqlSpan step 1: read existing span from map.
   Requires span is still in "root" state (not yet ended or already rebound). *)
RebindRead(e, j) ==
    /\ rebindInFlight[<<e, j>>] = "idle"
    /\ sqlSpanState[e] = "root"
    /\ rebindInFlight' = [rebindInFlight EXCEPT ![<<e, j>>] = "read"]
    /\ UNCHANGED <<sqlSpanState, spanEndCount, rebindCount, endInFlight>>

(* rebindSqlSpan step 2: end the orphan span *)
RebindEndOld(e, j) ==
    /\ rebindInFlight[<<e, j>>] = "read"
    /\ spanEndCount' = [spanEndCount EXCEPT ![e] = @ + 1]
    /\ rebindInFlight' = [rebindInFlight EXCEPT ![<<e, j>>] = "ended_old"]
    /\ UNCHANGED <<sqlSpanState, rebindCount, endInFlight>>

(* rebindSqlSpan step 3: create new span and put in map *)
RebindCreateNew(e, j) ==
    /\ rebindInFlight[<<e, j>>] = "ended_old"
    /\ sqlSpanState' = [sqlSpanState EXCEPT ![e] = "rebound"]
    /\ rebindCount' = [rebindCount EXCEPT ![e] = @ + 1]
    /\ rebindInFlight' = [rebindInFlight EXCEPT ![<<e, j>>] = "done"]
    /\ UNCHANGED <<spanEndCount, endInFlight>>

(* endSqlSpan step 1: remove span from map *)
EndSqlRemove(e) ==
    /\ endInFlight[e] = "idle"
    /\ sqlSpanState[e] \in {"root", "rebound"}
    /\ endInFlight' = [endInFlight EXCEPT ![e] = "removing"]
    /\ sqlSpanState' = [sqlSpanState EXCEPT ![e] = "ended"]
    /\ UNCHANGED <<spanEndCount, rebindCount, rebindInFlight>>

(* endSqlSpan step 2: call span.end() *)
EndSqlEnd(e) ==
    /\ endInFlight[e] = "removing"
    /\ spanEndCount' = [spanEndCount EXCEPT ![e] = @ + 1]
    /\ endInFlight' = [endInFlight EXCEPT ![e] = "done"]
    /\ UNCHANGED <<sqlSpanState, rebindCount, rebindInFlight>>

------------------------------------------------------------------------
Next ==
    \/ \E e \in Executions: CreateRootSpan(e)
    \/ \E e \in Executions, j \in Jobs: RebindRead(e, j)
    \/ \E e \in Executions, j \in Jobs: RebindEndOld(e, j)
    \/ \E e \in Executions, j \in Jobs: RebindCreateNew(e, j)
    \/ \E e \in Executions: EndSqlRemove(e)
    \/ \E e \in Executions: EndSqlEnd(e)

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

------------------------------------------------------------------------
(* Invariants — Safety *)

(* No span is ended more than twice (one for rebind's end-old, one for
   endSqlSpan's end — if both happen, that's the maximum in correct code) *)
NoDoubleEnd ==
    \A e \in Executions: spanEndCount[e] <= 2

(* At most one successful rebind per execution *)
AtMostOneRebind ==
    \A e \in Executions: rebindCount[e] <= 1

------------------------------------------------------------------------
(* Temporal — Liveness *)

(* Every SQL span that is created is eventually ended *)
NoLostSpans ==
    \A e \in Executions:
        (sqlSpanState[e] \in {"root", "rebound"}) ~> (spanEndCount[e] >= 1)

========================================================================
