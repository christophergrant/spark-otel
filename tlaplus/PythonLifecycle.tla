------------------------ MODULE PythonLifecycle ------------------------
(*
 * Merged model of Python instrumentation lifecycle.
 *
 * Combines:
 *   - claude/PythonInstrumentation.tla: thread-level lock model
 *     (pc, lockHolder, fairness for mutual exclusion)
 *   - codex/PythonAutoConnectLifecycle.tla: session state
 *     (activeSession, sdkMode, connectInstalled, interceptorDepth)
 *
 * Multiple threads race to call instrument(). The implementation uses
 * threading.Lock + global _instrumented boolean. Inside the critical
 * section, the winner configures either Classic or Connect mode,
 * updating session state atomically.
 *
 * Invariants:
 *   MutualExclusion         — at most one thread in critical section
 *   AtMostOnePatch          — patching happens at most once
 *   NoStackedConnectInterceptors — interceptorDepth <= 1
 *   ConnectOwnership        — Connect state is consistent when installed
 *
 * Temporal:
 *   NoStarvation            — every waiting thread eventually finishes
 *   EventualPatch           — if any thread calls instrument, patching happens
 *
 * TLC Configuration:
 *   CONSTANTS: Threads = {t1, t2, t3}
 *   INVARIANT: TypeOK, MutualExclusion, AtMostOnePatch,
 *              NoStackedConnectInterceptors, ConnectOwnership
 *   PROPERTY: NoStarvation, EventualPatch
 *   Workers: 2
 *)

EXTENDS Integers, FiniteSets, TLC

CONSTANTS Threads

\* Session types
NoneSession == "None"
ClassicSession == "ClassicSession"
ConnectSession == "ConnectSession"
Sessions == {ClassicSession, ConnectSession}
SdkModes == {"none", "classic", "connect"}

\* Non-deterministic choice of instrumentation mode per thread
InstrModes == {"classic", "connect"}

VARIABLES
    \* --- Thread control (from PythonInstrumentation) ---
    pc,               \* [Threads -> {"idle", "waiting", "acquired", "patching", "done"}]
    lockHolder,       \* Threads \cup {"none"}
    patchCount,       \* Nat — how many times patching was performed

    \* --- Session state (from PythonAutoConnectLifecycle) ---
    instrumented,     \* Boolean
    activeSession,    \* Sessions \cup {NoneSession}
    sdkMode,          \* SdkModes
    connectInstalled, \* Boolean
    interceptorDepth, \* 0..1

    \* --- Per-thread choice ---
    chosenMode        \* [Threads -> InstrModes] — what mode a thread would install

vars == <<pc, lockHolder, patchCount, instrumented, activeSession,
          sdkMode, connectInstalled, interceptorDepth, chosenMode>>

TypeOK ==
    /\ pc \in [Threads -> {"idle", "waiting", "acquired", "patching", "done"}]
    /\ lockHolder \in Threads \cup {"none"}
    /\ patchCount \in 0..1
    /\ instrumented \in BOOLEAN
    /\ activeSession \in Sessions \cup {NoneSession}
    /\ sdkMode \in SdkModes
    /\ connectInstalled \in BOOLEAN
    /\ interceptorDepth \in 0..1
    /\ chosenMode \in [Threads -> InstrModes]

Init ==
    /\ pc = [t \in Threads |-> "idle"]
    /\ lockHolder = "none"
    /\ patchCount = 0
    /\ instrumented = FALSE
    /\ activeSession = NoneSession
    /\ sdkMode = "none"
    /\ connectInstalled = FALSE
    /\ interceptorDepth = 0
    /\ chosenMode \in [Threads -> InstrModes]  \* non-deterministic initial choice

------------------------------------------------------------------------
(* Thread actions *)

(* Thread decides to call instrument() *)
CallInstrument(t) ==
    /\ pc[t] = "idle"
    /\ pc' = [pc EXCEPT ![t] = "waiting"]
    /\ UNCHANGED <<lockHolder, patchCount, instrumented, activeSession,
                    sdkMode, connectInstalled, interceptorDepth, chosenMode>>

(* Thread acquires the lock *)
AcquireLock(t) ==
    /\ pc[t] = "waiting"
    /\ lockHolder = "none"
    /\ lockHolder' = t
    /\ pc' = [pc EXCEPT ![t] = "acquired"]
    /\ UNCHANGED <<patchCount, instrumented, activeSession,
                    sdkMode, connectInstalled, interceptorDepth, chosenMode>>

(* Thread checks _instrumented flag — already done, release and return *)
CheckAlreadyDone(t) ==
    /\ pc[t] = "acquired"
    /\ lockHolder = t
    /\ instrumented = TRUE
    /\ lockHolder' = "none"
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED <<patchCount, instrumented, activeSession,
                    sdkMode, connectInstalled, interceptorDepth, chosenMode>>

(* Thread checks _instrumented flag — not done, proceed to patch.
   Sets instrumented=TRUE and configures session state based on chosenMode. *)
CheckNotDoneAndPatch(t) ==
    /\ pc[t] = "acquired"
    /\ lockHolder = t
    /\ instrumented = FALSE
    /\ instrumented' = TRUE
    /\ pc' = [pc EXCEPT ![t] = "patching"]
    \* Configure session state based on chosen mode
    /\ IF chosenMode[t] = "classic"
       THEN /\ activeSession' = ClassicSession
            /\ sdkMode' = "classic"
            /\ connectInstalled' = FALSE
            /\ interceptorDepth' = 0
       ELSE /\ activeSession' = ConnectSession
            /\ sdkMode' = "connect"
            /\ connectInstalled' = TRUE
            /\ interceptorDepth' = 1
    /\ UNCHANGED <<lockHolder, patchCount, chosenMode>>

(* Thread finishes patching and releases lock *)
FinishPatch(t) ==
    /\ pc[t] = "patching"
    /\ lockHolder = t
    /\ patchCount' = patchCount + 1
    /\ lockHolder' = "none"
    /\ pc' = [pc EXCEPT ![t] = "done"]
    /\ UNCHANGED <<instrumented, activeSession, sdkMode,
                    connectInstalled, interceptorDepth, chosenMode>>

------------------------------------------------------------------------
Next ==
    \E t \in Threads:
        \/ CallInstrument(t)
        \/ AcquireLock(t)
        \/ CheckAlreadyDone(t)
        \/ CheckNotDoneAndPatch(t)
        \/ FinishPatch(t)

Fairness ==
    \A t \in Threads:
        /\ WF_vars(AcquireLock(t))
        /\ WF_vars(CheckAlreadyDone(t))
        /\ WF_vars(CheckNotDoneAndPatch(t))
        /\ WF_vars(FinishPatch(t))

Spec == Init /\ [][Next]_vars /\ Fairness

------------------------------------------------------------------------
(* Invariants — Safety *)

(* At most one thread holds the lock *)
MutualExclusion ==
    Cardinality({t \in Threads: pc[t] \in {"acquired", "patching"}}) <= 1

(* Patching happens at most once *)
AtMostOnePatch ==
    patchCount <= 1

(* No stacked Connect interceptors *)
NoStackedConnectInterceptors ==
    interceptorDepth <= 1

(* Connect ownership is consistent *)
ConnectOwnership ==
    connectInstalled =>
        /\ instrumented
        /\ activeSession = ConnectSession
        /\ sdkMode = "connect"
        /\ interceptorDepth = 1

------------------------------------------------------------------------
(* Temporal — Liveness *)

(* Every thread that calls instrument() eventually reaches "done" *)
NoStarvation ==
    \A t \in Threads:
        (pc[t] = "waiting") ~> (pc[t] = "done")

(* Patching eventually happens if any thread calls instrument *)
EventualPatch ==
    (\E t \in Threads: pc[t] = "waiting") ~> (patchCount = 1)

========================================================================
