---------------------- MODULE PythonInstrumentation ----------------------
(*
 * Models the Python auto-instrumentation guard in auto.py.
 *
 * Multiple threads may call instrument() concurrently. The implementation
 * uses a threading.Lock + global boolean to ensure patching happens
 * exactly once.
 *
 * Pattern:
 *   _lock = threading.Lock()
 *   _instrumented = False
 *
 *   def instrument():
 *       with _lock:
 *           if _instrumented:
 *               return
 *           _instrumented = True
 *           _patch_spark_session_sql()
 *           _patch_dataframe_actions()
 *
 * We check:
 *   - ExactlyOnce:     patching occurs exactly once
 *   - MutualExclusion: at most one thread is in the critical section
 *   - NoStarvation:    every calling thread eventually returns
 *
 * TLC Configuration:
 *   CONSTANTS: Threads = {t1, t2, t3}
 *   INVARIANT: TypeOK, MutualExclusion, AtMostOnePatch
 *   PROPERTY: NoStarvation
 *   Workers: 1
 *)

EXTENDS Integers, FiniteSets, TLC

CONSTANTS Threads

VARIABLES
    pc,            \* [Threads -> {"idle", "waiting", "acquired", "patching", "done"}]
    lockHolder,    \* Threads \cup {"none"}
    instrumented,  \* Boolean
    patchCount     \* Nat — how many times patching was performed

vars == <<pc, lockHolder, instrumented, patchCount>>

TypeOK ==
    /\ pc \in [Threads -> {"idle", "waiting", "acquired", "patching", "done"}]
    /\ lockHolder \in Threads \cup {"none"}
    /\ instrumented \in BOOLEAN
    /\ patchCount \in Nat

Init ==
    /\ pc = [t \in Threads |-> "idle"]
    /\ lockHolder = "none"
    /\ instrumented = FALSE
    /\ patchCount = 0

------------------------------------------------------------------------
(* Thread actions *)

(* Thread decides to call instrument() *)
CallInstrument(t) ==
    /\ pc[t] = "idle"
    /\ pc' = [pc EXCEPT ![t] = "waiting"]
    /\ UNCHANGED <<lockHolder, instrumented, patchCount>>

(* Thread acquires the lock *)
AcquireLock(t) ==
    /\ pc[t] = "waiting"
    /\ lockHolder = "none"
    /\ lockHolder' = t
    /\ pc' = [pc EXCEPT ![t] = "acquired"]
    /\ UNCHANGED <<instrumented, patchCount>>

(* Thread checks _instrumented flag — already done, release and return *)
CheckAlreadyDone(t) ==
    /\ pc[t] = "acquired"
    /\ lockHolder = t
    /\ instrumented = TRUE
    /\ lockHolder' = "none"
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED <<instrumented, patchCount>>

(* Thread checks _instrumented flag — not done, proceed to patch *)
CheckNotDone(t) ==
    /\ pc[t] = "acquired"
    /\ lockHolder = t
    /\ instrumented = FALSE
    /\ instrumented' = TRUE
    /\ pc' = [pc EXCEPT ![t] = "patching"]
    /\ UNCHANGED <<lockHolder, patchCount>>

(* Thread performs patching and releases lock *)
DoPatch(t) ==
    /\ pc[t] = "patching"
    /\ lockHolder = t
    /\ patchCount' = patchCount + 1
    /\ lockHolder' = "none"
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED instrumented

------------------------------------------------------------------------
Next ==
    \E t \in Threads:
        \/ CallInstrument(t)
        \/ AcquireLock(t)
        \/ CheckAlreadyDone(t)
        \/ CheckNotDone(t)
        \/ DoPatch(t)

Fairness ==
    \A t \in Threads:
        /\ WF_vars(AcquireLock(t))
        /\ WF_vars(CheckAlreadyDone(t))
        /\ WF_vars(CheckNotDone(t))
        /\ WF_vars(DoPatch(t))

Spec == Init /\ [][Next]_vars /\ Fairness

------------------------------------------------------------------------
(* Invariants — Safety *)

(* At most one thread holds the lock *)
MutualExclusion ==
    Cardinality({t \in Threads: pc[t] \in {"acquired", "patching"}}) <= 1

(* Patching happens at most once *)
AtMostOnePatch ==
    patchCount <= 1

------------------------------------------------------------------------
(* Temporal — Liveness *)

(* Every thread that calls instrument() eventually reaches "done" *)
NoStarvation ==
    \A t \in Threads:
        (pc[t] = "waiting") ~> (pc[t] = "done")

(* Patching eventually happens if any thread calls instrument *)
EventualPatch ==
    (\E t \in Threads: pc[t] = "waiting") ~> (patchCount = 1)

==========================================================================
