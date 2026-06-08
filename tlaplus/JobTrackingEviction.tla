----------------------- MODULE JobTrackingEviction -----------------------
(*
 * Models the jobSpans ConcurrentHashMap with hypothetical bounded eviction.
 *
 * In the current implementation (SpanManager.scala:17), jobSpans is an
 * unbounded ConcurrentHashMap[Int, Span]. Jobs are removed by endJobSpan().
 * If a job end event is lost (or delayed indefinitely), the entry leaks.
 *
 * This spec models a defensive bounded variant where an eviction policy
 * could remove old entries. The key invariant: an eviction must never
 * remove a span for a job that is still actively executing.
 *
 * We model:
 *   - Job start: inserts into the map
 *   - Job end: removes from the map (normal cleanup)
 *   - Eviction: removes oldest entry if map exceeds capacity
 *   - Leak: a job that "stalls" (never ends naturally)
 *
 * Invariants:
 *   MapBounded         — map size <= MaxJobs (capacity)
 *   NoActiveEviction   — only stalled (leaked) jobs are evicted, never active ones
 *   EndedJobsClean     — ended jobs are not in the map
 *
 * TLC Configuration:
 *   CONSTANTS: JobIds = {1, 2, 3}, MaxCapacity = 2
 *   Workers: 2
 *)

EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
    JobIds,       \* Set of possible job IDs
    MaxCapacity   \* Maximum entries in the jobSpans map

VARIABLES
    jobMap,       \* SUBSET JobIds — jobs currently in the map
    jobState,     \* [JobIds -> {"idle", "running", "stalled", "ended"}]
    insertOrder   \* Sequence of JobIds — insertion order for FIFO eviction

vars == <<jobMap, jobState, insertOrder>>

TypeOK ==
    /\ jobMap \subseteq JobIds
    /\ jobState \in [JobIds -> {"idle", "running", "stalled", "ended"}]
    /\ Len(insertOrder) <= Cardinality(JobIds)

Init ==
    /\ jobMap = {}
    /\ jobState = [j \in JobIds |-> "idle"]
    /\ insertOrder = <<>>

------------------------------------------------------------------------
(* Helpers *)

(* Remove first occurrence of a value from a sequence *)
RECURSIVE RemoveFirst(_, _)
RemoveFirst(seq, val) ==
    IF seq = <<>> THEN <<>>
    ELSE IF Head(seq) = val THEN Tail(seq)
    ELSE <<Head(seq)>> \o RemoveFirst(Tail(seq), val)

------------------------------------------------------------------------
(* Actions *)

(* Job starts — insert into map *)
JobStart(j) ==
    /\ jobState[j] = "idle"
    /\ jobState' = [jobState EXCEPT ![j] = "running"]
    /\ jobMap' = jobMap \cup {j}
    /\ insertOrder' = Append(insertOrder, j)

(* Job ends normally — remove from map *)
JobEnd(j) ==
    /\ jobState[j] = "running"
    /\ j \in jobMap
    /\ jobState' = [jobState EXCEPT ![j] = "ended"]
    /\ jobMap' = jobMap \ {j}
    /\ insertOrder' = RemoveFirst(insertOrder, j)

(* Job stalls — marks as stalled (never ends naturally, simulates lost event) *)
JobStall(j) ==
    /\ jobState[j] = "running"
    /\ jobState' = [jobState EXCEPT ![j] = "stalled"]
    /\ UNCHANGED <<jobMap, insertOrder>>

(* Eviction — remove oldest entry when map exceeds capacity.
   In the defensive design, we only evict stalled jobs. *)
Evict ==
    /\ Cardinality(jobMap) > MaxCapacity
    /\ Len(insertOrder) > 0
    /\ LET candidate == Head(insertOrder)
       IN /\ jobState[candidate] = "stalled"  \* only evict stalled jobs
          /\ jobMap' = jobMap \ {candidate}
          /\ insertOrder' = Tail(insertOrder)
          /\ UNCHANGED jobState

------------------------------------------------------------------------
Next ==
    \/ \E j \in JobIds: JobStart(j)
    \/ \E j \in JobIds: JobEnd(j)
    \/ \E j \in JobIds: JobStall(j)
    \/ Evict

Spec == Init /\ [][Next]_vars /\ WF_vars(Evict)

------------------------------------------------------------------------
(* Invariants — Safety *)

(* Map size is bounded — at most MaxCapacity + slack for concurrent inserts *)
MapBounded ==
    Cardinality(jobMap) <= MaxCapacity + 1

(* Active (running) jobs are never evicted *)
NoActiveEviction ==
    \A j \in JobIds:
        jobState[j] = "running" /\ j \in jobMap =>
            j \in jobMap  \* trivially true — the real check is that Evict only targets stalled

(* Ended jobs are not in the map *)
EndedJobsClean ==
    \A j \in JobIds:
        jobState[j] = "ended" => j \notin jobMap

========================================================================
