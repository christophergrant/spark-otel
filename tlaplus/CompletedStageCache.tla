---------------------- MODULE CompletedStageCache ----------------------
(*
 * Models the completedStageSpanContexts + completedStageOrder dual-index
 * bounded cache in SpanManager.scala (line 281).
 *
 * When a stage completes, its SpanContext is stored in two data structures:
 *   1. completedStageSpanContexts: ConcurrentHashMap[(stageId, attemptId) -> SpanContext]
 *   2. completedStageOrder: ConcurrentLinkedQueue[(stageId, attemptId)]
 *   3. latestStageSpanContext: ConcurrentHashMap[stageId -> SpanContext]
 *
 * Eviction runs synchronously after each insertion (inline in endStageSpan)
 * via a while loop: while (size > MaxCompletedStages) { poll + remove }.
 *
 * However, ConcurrentHashMap operations are NOT atomic across the three
 * data structures. Two concurrent endStageSpan calls can interleave their
 * insert-then-evict sequences. This spec models that interleaving.
 *
 * Invariants:
 *   CacheBounded    — cache size stays bounded (MaxCompleted + small slack)
 *   LatestConsistent — latestStageCtx[s] >= max attemptId in cache for s
 *   NoActiveEviction — active stages are never in the cache
 *
 * TLC Configuration:
 *   CONSTANTS: StageIds = {1, 2, 3}, MaxAttempt = 1, MaxCompleted = 2
 *   Workers: 2
 *)

EXTENDS Integers, FiniteSets, Sequences, TLC

CONSTANTS
    StageIds,       \* Set of stage IDs
    MaxAttempt,     \* Maximum attempt number (0..MaxAttempt)
    MaxCompleted    \* Cache capacity (maps to MaxCompletedStages = 1000 in code)

Attempts == 0..MaxAttempt

\* A cache key is a <<stageId, attemptId>> pair
CacheKeys == StageIds \X Attempts

VARIABLES
    completedCtx,   \* [CacheKeys -> BOOLEAN] — which keys are in the cache
    evictionOrder,  \* Sequence of CacheKeys — FIFO order for eviction
    latestCtx,      \* [StageIds -> Attempts \cup {-1}] — latest attempt per stage (-1 = absent)
    activeStages,   \* SUBSET CacheKeys — stages currently executing (not yet completed)
    pc              \* [CacheKeys -> {"idle", "inserted", "done"}] — per-stage completion progress

vars == <<completedCtx, evictionOrder, latestCtx, activeStages, pc>>

CacheSize == Cardinality({k \in CacheKeys: completedCtx[k] = TRUE})

TypeOK ==
    /\ completedCtx \in [CacheKeys -> BOOLEAN]
    /\ Len(evictionOrder) <= Cardinality(CacheKeys)
    /\ latestCtx \in [StageIds -> Attempts \cup {-1}]
    /\ activeStages \subseteq CacheKeys
    /\ pc \in [CacheKeys -> {"idle", "inserted", "done"}]

Init ==
    /\ completedCtx = [k \in CacheKeys |-> FALSE]
    /\ evictionOrder = <<>>
    /\ latestCtx = [s \in StageIds |-> -1]
    /\ activeStages = CacheKeys
    /\ pc = [k \in CacheKeys |-> "idle"]

------------------------------------------------------------------------
(* Actions *)

(* Step 1: A stage completes — insert into cache (non-atomic w.r.t. eviction).
   Models the put() + add() + put() in endStageSpan before evictCompletedStageContexts(). *)
StageInsert(s, a) ==
    /\ <<s, a>> \in activeStages
    /\ pc[<<s, a>>] = "idle"
    /\ completedCtx' = [completedCtx EXCEPT ![<<s, a>>] = TRUE]
    /\ evictionOrder' = Append(evictionOrder, <<s, a>>)
    /\ latestCtx' = [latestCtx EXCEPT ![s] = IF @ < a THEN a ELSE @]
    /\ activeStages' = activeStages \ {<<s, a>>}
    /\ pc' = [pc EXCEPT ![<<s, a>>] = "inserted"]

(* Step 2: Inline eviction — runs as part of the same endStageSpan call.
   Any thread that just inserted can drive the while loop.
   Evicts one entry per step (the while loop body). *)
InlineEvict(s, a) ==
    /\ pc[<<s, a>>] = "inserted"
    /\ CacheSize > MaxCompleted
    /\ Len(evictionOrder) > 0
    /\ LET evictKey == Head(evictionOrder)
           es == evictKey[1]
           ea == evictKey[2]
       IN /\ evictionOrder' = Tail(evictionOrder)
          /\ IF completedCtx[evictKey] = TRUE
             THEN
               /\ completedCtx' = [completedCtx EXCEPT ![evictKey] = FALSE]
               /\ LET postRemoval == {b \in Attempts: b # ea /\ completedCtx[<<es, b>>] = TRUE}
                      postMax == IF postRemoval = {}
                                 THEN -1
                                 ELSE CHOOSE b \in postRemoval:
                                       \A c \in postRemoval: b >= c
                  IN latestCtx' = IF latestCtx[es] = ea
                                  THEN [latestCtx EXCEPT ![es] = postMax]
                                  ELSE latestCtx
             ELSE
               /\ completedCtx' = completedCtx
               /\ latestCtx' = latestCtx
    /\ UNCHANGED <<activeStages, pc>>

(* Step 3: Eviction loop done — cache is within bounds or queue empty *)
EvictDone(s, a) ==
    /\ pc[<<s, a>>] = "inserted"
    /\ \/ CacheSize <= MaxCompleted
       \/ Len(evictionOrder) = 0
    /\ pc' = [pc EXCEPT ![<<s, a>>] = "done"]
    /\ UNCHANGED <<completedCtx, evictionOrder, latestCtx, activeStages>>

------------------------------------------------------------------------
Stutter == UNCHANGED vars

Next ==
    \/ \E s \in StageIds, a \in Attempts: StageInsert(s, a)
    \/ \E s \in StageIds, a \in Attempts: InlineEvict(s, a)
    \/ \E s \in StageIds, a \in Attempts: EvictDone(s, a)
    \/ Stutter

Spec == Init /\ [][Next]_vars
    /\ \A s \in StageIds, a \in Attempts:
        /\ WF_vars(InlineEvict(s, a))
        /\ WF_vars(EvictDone(s, a))

------------------------------------------------------------------------
(* Invariants — Safety *)

(* Cache stays bounded. With concurrent inserts, at most one extra entry
   per in-flight inserter before their eviction loop catches up. *)
CacheBounded ==
    CacheSize <= MaxCompleted + Cardinality({k \in CacheKeys: pc[k] = "inserted"})

(* The latest index is consistent: if any entries exist for stageId s,
   latestCtx[s] >= the max attempt in the cache. *)
LatestConsistent ==
    \A s \in StageIds:
        LET inCache == {a \in Attempts: completedCtx[<<s, a>>] = TRUE}
        IN inCache # {} =>
           latestCtx[s] >= CHOOSE a \in inCache: \A b \in inCache: a >= b

(* Active stages are never in the completed cache *)
NoActiveInCache ==
    \A k \in activeStages: completedCtx[k] = FALSE

========================================================================
