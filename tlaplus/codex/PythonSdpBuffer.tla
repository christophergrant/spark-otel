---- MODULE PythonSdpBuffer ----
EXTENDS Naturals, Sequences

(*
Small model of SDP buffering in:
- python/pyspark_otel/sdp.py

Focus:
- bounded per-update buffering
- oldest-event drop on overflow
- terminal emission clears state
*)

CONSTANT MaxEventsPerUpdate, MaxDropped

Updates == {"U0", "U1"}
EventKinds == {"Create", "Flow", "Progress", "Terminal"}

VARIABLES pending, dropped, emitted

vars == <<pending, dropped, emitted>>

Contains(seq, value) ==
  \E i \in 1..Len(seq): seq[i] = value

BoundedAppend(seq, value) ==
  IF Len(seq) < MaxEventsPerUpdate
    THEN Append(seq, value)
    ELSE Append(Tail(seq), value)

CapInc(value, limit) == IF value < limit THEN value + 1 ELSE limit

Init ==
  /\ pending = [u \in Updates |-> <<>>]
  /\ dropped = [u \in Updates |-> 0]
  /\ emitted = {}

Receive(u, e) ==
  /\ u \in Updates
  /\ e \in EventKinds
  /\ u \notin emitted
  /\ pending' = [pending EXCEPT ![u] = BoundedAppend(@, e)]
  /\ dropped' =
      [dropped EXCEPT ![u] =
        IF Len(pending[u]) < MaxEventsPerUpdate THEN @ ELSE CapInc(@, MaxDropped)]
  /\ emitted' = emitted

TerminalEmit(u) ==
  /\ u \in Updates
  /\ pending[u] # <<>>
  /\ Contains(pending[u], "Terminal")
  /\ pending' = [pending EXCEPT ![u] = <<>>]
  /\ dropped' = [dropped EXCEPT ![u] = 0]
  /\ emitted' = emitted \cup {u}

Flush(u) ==
  /\ u \in Updates
  /\ pending[u] # <<>>
  /\ pending' = [pending EXCEPT ![u] = <<>>]
  /\ dropped' = [dropped EXCEPT ![u] = 0]
  /\ emitted' = emitted \cup {u}

Stutter == UNCHANGED vars

Next ==
  \/ \E u \in Updates: \E e \in EventKinds: Receive(u, e)
  \/ \E u \in Updates: TerminalEmit(u)
  \/ \E u \in Updates: Flush(u)
  \/ Stutter

TypeOK ==
  /\ pending \in [Updates -> Seq(EventKinds)]
  /\ dropped \in [Updates -> 0..MaxDropped]
  /\ emitted \subseteq Updates

PendingIsBounded ==
  \A u \in Updates: Len(pending[u]) <= MaxEventsPerUpdate

DroppedIsNonNegative ==
  \A u \in Updates: dropped[u] \in Nat

EmittedUpdatesAreCleared ==
  \A u \in emitted: pending[u] = <<>>

Spec ==
  Init
    /\ [][Next]_vars
    /\ \A u \in Updates: WF_vars(TerminalEmit(u))

====
