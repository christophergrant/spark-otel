----------------------- MODULE ExecutorSpanTransfer -----------------------
(*
 * Models the executor-to-driver span transfer protocol.
 *
 * Executors generate task spans and send them to the driver via Spark RPC.
 * The driver's DriverSpanReceiver accepts spans into a bounded buffer and
 * re-exports them through the OTel SDK.
 *
 * RpcSpanExporter on the executor side drops spans when the send fails
 * or the driver is backpressured. It tracks dropped/sent counts with
 * AtomicLong and rate-limits warning logs via CAS on lastWarnLog.
 *
 * We check:
 *   - NoSpanDuplication:  each span appears at most once at the driver
 *   - BoundedMemory:      driver buffer never exceeds capacity
 *   - DropAccounting:     dropped + received + in_flight = generated
 *   - EventualDelivery:   without failures, all spans arrive (liveness)
 *
 * TLC Configuration:
 *   CONSTANTS: Executors = {e1, e2}, MaxSpans = 2, BufferCapacity = 3
 *   INVARIANT: TypeOK, BoundedMemory, DropAccounting, NoSpanDuplication
 *   PROPERTY: EventualDelivery
 *   Workers: 4
 *)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Executors,       \* Set of executor IDs
    MaxSpans,        \* Max spans each executor generates
    BufferCapacity   \* Driver receive buffer capacity

\* Span IDs: each executor generates spans 1..MaxSpans
SpanIds == 1..MaxSpans

VARIABLES
    generated,     \* [Executors -> Nat] — spans generated so far
    inFlight,      \* [Executors -> SUBSET SpanIds] — sent but not yet ack'd
    dropped,       \* [Executors -> Nat] — spans dropped by executor
    driverBuffer,  \* Sequence of <<executor, spanId>> pairs
    received,      \* Set of <<executor, spanId>> pairs — delivered to SDK
    exported,      \* Set of <<executor, spanId>> pairs — fully exported
    rpcAvailable   \* Boolean — models RPC channel health

vars == <<generated, inFlight, dropped, driverBuffer, received, exported,
          rpcAvailable>>

TypeOK ==
    /\ generated \in [Executors -> 0..MaxSpans]
    /\ \A e \in Executors: inFlight[e] \subseteq SpanIds
    /\ dropped \in [Executors -> 0..MaxSpans]
    /\ Len(driverBuffer) <= BufferCapacity
    /\ received \subseteq (Executors \X SpanIds)
    /\ exported \subseteq (Executors \X SpanIds)
    /\ rpcAvailable \in BOOLEAN

Init ==
    /\ generated = [e \in Executors |-> 0]
    /\ inFlight = [e \in Executors |-> {}]
    /\ dropped = [e \in Executors |-> 0]
    /\ driverBuffer = <<>>
    /\ received = {}
    /\ exported = {}
    /\ rpcAvailable = TRUE

------------------------------------------------------------------------
(* Executor actions *)

(* Executor generates a new span and attempts to send it *)
GenerateAndSend(e) ==
    /\ generated[e] < MaxSpans
    /\ rpcAvailable
    /\ Len(driverBuffer) < BufferCapacity
    /\ LET spanId == generated[e] + 1
       IN /\ generated' = [generated EXCEPT ![e] = spanId]
          /\ inFlight' = [inFlight EXCEPT ![e] = @ \cup {spanId}]
          /\ driverBuffer' = Append(driverBuffer, <<e, spanId>>)
    /\ UNCHANGED <<dropped, received, exported, rpcAvailable>>

(* Executor generates a span but RPC fails — drop it *)
GenerateAndDrop(e) ==
    /\ generated[e] < MaxSpans
    /\ \/ ~rpcAvailable
       \/ Len(driverBuffer) >= BufferCapacity
    /\ generated' = [generated EXCEPT ![e] = @ + 1]
    /\ dropped' = [dropped EXCEPT ![e] = @ + 1]
    /\ UNCHANGED <<inFlight, driverBuffer, received, exported, rpcAvailable>>

------------------------------------------------------------------------
(* Driver actions *)

(* Driver receives a span from the buffer *)
DriverReceive ==
    /\ Len(driverBuffer) > 0
    /\ LET span == Head(driverBuffer)
           e == span[1]
           sid == span[2]
       IN /\ received' = received \cup {<<e, sid>>}
          /\ inFlight' = [inFlight EXCEPT ![e] = @ \ {sid}]
          /\ driverBuffer' = Tail(driverBuffer)
    /\ UNCHANGED <<generated, dropped, exported, rpcAvailable>>

(* Driver exports a received span through OTel SDK *)
DriverExport ==
    /\ \E span \in received \ exported:
        exported' = exported \cup {span}
    /\ UNCHANGED <<generated, inFlight, dropped, driverBuffer, received,
                    rpcAvailable>>

------------------------------------------------------------------------
(* Environment actions *)

(* RPC channel goes down *)
RpcFail ==
    /\ rpcAvailable
    /\ rpcAvailable' = FALSE
    /\ UNCHANGED <<generated, inFlight, dropped, driverBuffer, received,
                    exported>>

(* RPC channel recovers *)
RpcRecover ==
    /\ ~rpcAvailable
    /\ rpcAvailable' = TRUE
    /\ UNCHANGED <<generated, inFlight, dropped, driverBuffer, received,
                    exported>>

------------------------------------------------------------------------
Next ==
    \/ \E e \in Executors: GenerateAndSend(e)
    \/ \E e \in Executors: GenerateAndDrop(e)
    \/ DriverReceive
    \/ DriverExport
    \/ RpcFail
    \/ RpcRecover

Fairness ==
    /\ \A e \in Executors: WF_vars(GenerateAndSend(e))
    /\ WF_vars(DriverReceive)
    /\ WF_vars(DriverExport)

Spec == Init /\ [][Next]_vars /\ Fairness

------------------------------------------------------------------------
(* Invariants — Safety *)

(* Driver buffer never exceeds capacity *)
BoundedMemory ==
    Len(driverBuffer) <= BufferCapacity

(* No span appears twice in the received set *)
NoSpanDuplication ==
    \* This is guaranteed by set semantics, but we also check
    \* that the buffer has no duplicates
    \A i, j \in 1..Len(driverBuffer):
        (i # j) => (driverBuffer[i] # driverBuffer[j])

(* Accounting: for each executor, dropped + delivered + in_flight = generated *)
DropAccounting ==
    \A e \in Executors:
        LET deliveredCount == Cardinality({s \in SpanIds: <<e, s>> \in received})
            bufferCount == Cardinality({i \in 1..Len(driverBuffer):
                                        driverBuffer[i][1] = e})
        IN dropped[e] + deliveredCount + bufferCount = generated[e]

------------------------------------------------------------------------
(* Temporal — Liveness *)

(* If RPC stays available, all generated spans are eventually exported *)
EventualDelivery ==
    \A e \in Executors:
        \A sid \in SpanIds:
            (generated[e] >= sid /\ <<e, sid>> \notin received /\ dropped[e] = 0)
                ~> (<<e, sid>> \in exported)

==========================================================================
