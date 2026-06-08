---- MODULE JvmListenerLifecycle ----
EXTENDS Naturals, Sequences

(*
Small model of the JVM listener lifecycle in:
- jvm/src/main/scala/com/databrickslabs/otel/spark/OtelSparkListener.scala
- jvm/src/main/scala/com/databrickslabs/otel/spark/OtelEventProcessor.scala

Focus:
- one-time initialization
- bounded non-blocking dispatch
- degraded/fail-fast startup modes
- best-effort flush after AppEnd
*)

CONSTANT QueueCapacity, MaxDropped, MaxProcessed

Events == {"AppStart", "JobStart", "StageSubmitted", "TaskEnd", "AppEnd"}
RuntimeEvents == Events \ {"AppStart"}
Phases == {"Dormant", "Initialized", "Disabled", "Crashed"}

VARIABLES phase, queue, dropped, processedCount, appEndProcessed, flushRequested, flushDone, startupOutcome

vars ==
  <<phase, queue, dropped, processedCount, appEndProcessed, flushRequested, flushDone, startupOutcome>>

CapInc(value, limit) == IF value < limit THEN value + 1 ELSE limit

Init ==
  /\ phase = "Dormant"
  /\ queue = <<>>
  /\ dropped = 0
  /\ processedCount = 0
  /\ appEndProcessed = FALSE
  /\ flushRequested = FALSE
  /\ flushDone = FALSE
  /\ startupOutcome = "unseen"

StartSuccess ==
  /\ phase = "Dormant"
  /\ phase' = "Initialized"
  /\ queue' = Append(queue, "AppStart")
  /\ dropped' = dropped
  /\ processedCount' = processedCount
  /\ appEndProcessed' = appEndProcessed
  /\ flushRequested' = flushRequested
  /\ flushDone' = flushDone
  /\ startupOutcome' = "success"

StartDisabled ==
  /\ phase = "Dormant"
  /\ phase' = "Disabled"
  /\ queue' = queue
  /\ dropped' = CapInc(dropped, MaxDropped)
  /\ processedCount' = processedCount
  /\ appEndProcessed' = appEndProcessed
  /\ flushRequested' = flushRequested
  /\ flushDone' = flushDone
  /\ startupOutcome' = "disabled"

StartCrashed ==
  /\ phase = "Dormant"
  /\ phase' = "Crashed"
  /\ queue' = queue
  /\ dropped' = dropped
  /\ processedCount' = processedCount
  /\ appEndProcessed' = appEndProcessed
  /\ flushRequested' = flushRequested
  /\ flushDone' = flushDone
  /\ startupOutcome' = "crashed"

EnqueueEvent(e) ==
  /\ phase = "Initialized"
  /\ e \in RuntimeEvents
  /\ Len(queue) < QueueCapacity
  /\ phase' = phase
  /\ queue' = Append(queue, e)
  /\ dropped' = dropped
  /\ processedCount' = processedCount
  /\ appEndProcessed' = appEndProcessed
  /\ flushRequested' = flushRequested
  /\ flushDone' = flushDone
  /\ startupOutcome' = startupOutcome

DropOnOverflow(e) ==
  /\ phase = "Initialized"
  /\ e \in RuntimeEvents
  /\ Len(queue) = QueueCapacity
  /\ phase' = phase
  /\ queue' = queue
  /\ dropped' = CapInc(dropped, MaxDropped)
  /\ processedCount' = processedCount
  /\ appEndProcessed' = appEndProcessed
  /\ flushRequested' = flushRequested
  /\ flushDone' = flushDone
  /\ startupOutcome' = startupOutcome

DropWhileDisabled(e) ==
  /\ phase = "Disabled"
  /\ e \in RuntimeEvents
  /\ phase' = phase
  /\ queue' = queue
  /\ dropped' = CapInc(dropped, MaxDropped)
  /\ processedCount' = processedCount
  /\ appEndProcessed' = appEndProcessed
  /\ flushRequested' = flushRequested
  /\ flushDone' = flushDone
  /\ startupOutcome' = startupOutcome

ProcessNonTerminal ==
  /\ phase = "Initialized"
  /\ Len(queue) > 0
  /\ Head(queue) \in Events \ {"AppEnd"}
  /\ phase' = phase
  /\ queue' = Tail(queue)
  /\ dropped' = dropped
  /\ processedCount' = CapInc(processedCount, MaxProcessed)
  /\ appEndProcessed' = appEndProcessed
  /\ flushRequested' = flushRequested
  /\ flushDone' = flushDone
  /\ startupOutcome' = startupOutcome

ProcessAppEnd ==
  /\ phase = "Initialized"
  /\ Len(queue) > 0
  /\ Head(queue) = "AppEnd"
  /\ phase' = phase
  /\ queue' = Tail(queue)
  /\ dropped' = dropped
  /\ processedCount' = CapInc(processedCount, MaxProcessed)
  /\ appEndProcessed' = TRUE
  /\ flushRequested' = TRUE
  /\ flushDone' = flushDone
  /\ startupOutcome' = startupOutcome

ForceFlush ==
  /\ phase = "Initialized"
  /\ flushRequested
  /\ ~flushDone
  /\ phase' = phase
  /\ queue' = queue
  /\ dropped' = dropped
  /\ processedCount' = processedCount
  /\ appEndProcessed' = appEndProcessed
  /\ flushRequested' = flushRequested
  /\ flushDone' = TRUE
  /\ startupOutcome' = startupOutcome

Stutter == UNCHANGED vars

Next ==
  \/ StartSuccess
  \/ StartDisabled
  \/ StartCrashed
  \/ \E e \in RuntimeEvents: EnqueueEvent(e)
  \/ \E e \in RuntimeEvents: DropOnOverflow(e)
  \/ \E e \in RuntimeEvents: DropWhileDisabled(e)
  \/ ProcessNonTerminal
  \/ ProcessAppEnd
  \/ ForceFlush
  \/ Stutter

TypeOK ==
  /\ phase \in Phases
  /\ queue \in Seq(Events)
  /\ dropped \in 0..MaxDropped
  /\ processedCount \in 0..MaxProcessed
  /\ appEndProcessed \in BOOLEAN
  /\ flushRequested \in BOOLEAN
  /\ flushDone \in BOOLEAN
  /\ startupOutcome \in {"unseen", "success", "disabled", "crashed"}

QueueBound == Len(queue) <= QueueCapacity

FlushRequiresRequest == flushDone => flushRequested

CrashedIsTerminal == phase = "Crashed" => queue = <<>>

AppEndRequiresFlushRequest ==
  appEndProcessed => flushRequested

Spec ==
  Init
    /\ [][Next]_vars
    /\ WF_vars(ProcessNonTerminal)
    /\ WF_vars(ProcessAppEnd)
    /\ WF_vars(ForceFlush)

====
