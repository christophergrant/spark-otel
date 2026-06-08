---- MODULE PythonAutoConnectLifecycle ----
EXTENDS Naturals

(*
Small model of the Python instrumentation lifecycle in:
- python/pyspark_otel/auto.py
- python/pyspark_otel/connect.py

Focus:
- idempotent patching
- single authoritative Connect interceptor
- session replacement without interceptor stacking
- explicit uninstrument cleanup
*)

NoneSession == "None"
ClassicSession == "ClassicSession"
ConnectSession == "ConnectSession"
Sessions == {ClassicSession, ConnectSession}
Configs == {"Cfg0", "Cfg1"}
SdkModes == {"none", "classic", "connect"}

VARIABLES instrumented,
          patched,
          originalsSaved,
          activeSession,
          activeConfig,
          createSpans,
          sdkMode,
          connectInstalled,
          interceptorSession,
          interceptorDepth

vars ==
  <<instrumented,
    patched,
    originalsSaved,
    activeSession,
    activeConfig,
    createSpans,
    sdkMode,
    connectInstalled,
    interceptorSession,
    interceptorDepth>>

Init ==
  /\ instrumented = FALSE
  /\ patched = FALSE
  /\ originalsSaved = FALSE
  /\ activeSession = NoneSession
  /\ activeConfig = "None"
  /\ createSpans = FALSE
  /\ sdkMode = "none"
  /\ connectInstalled = FALSE
  /\ interceptorSession = NoneSession
  /\ interceptorDepth = 0

InstrumentClassic(cfg, spans) ==
  /\ cfg \in Configs
  /\ spans \in BOOLEAN
  /\ instrumented' = TRUE
  /\ patched' = TRUE
  /\ originalsSaved' = TRUE
  /\ activeSession' = ClassicSession
  /\ activeConfig' = cfg
  /\ createSpans' = spans
  /\ sdkMode' = IF spans THEN "classic" ELSE "none"
  /\ connectInstalled' = FALSE
  /\ interceptorSession' = NoneSession
  /\ interceptorDepth' = 0

InstrumentConnect(cfg, spans) ==
  /\ cfg \in Configs
  /\ spans \in BOOLEAN
  /\ instrumented' = TRUE
  /\ patched' = TRUE
  /\ originalsSaved' = TRUE
  /\ activeSession' = ConnectSession
  /\ activeConfig' = cfg
  /\ createSpans' = spans
  /\ sdkMode' = "connect"
  /\ connectInstalled' = TRUE
  /\ interceptorSession' = ConnectSession
  /\ interceptorDepth' = 1

Uninstrument ==
  /\ instrumented
  /\ instrumented' = FALSE
  /\ patched' = FALSE
  /\ originalsSaved' = FALSE
  /\ activeSession' = NoneSession
  /\ activeConfig' = "None"
  /\ createSpans' = FALSE
  /\ sdkMode' = "none"
  /\ connectInstalled' = FALSE
  /\ interceptorSession' = NoneSession
  /\ interceptorDepth' = 0

Stutter == UNCHANGED vars

Next ==
  \/ \E cfg \in Configs: \E spans \in BOOLEAN: InstrumentClassic(cfg, spans)
  \/ \E cfg \in Configs: \E spans \in BOOLEAN: InstrumentConnect(cfg, spans)
  \/ Uninstrument
  \/ Stutter

TypeOK ==
  /\ instrumented \in BOOLEAN
  /\ patched \in BOOLEAN
  /\ originalsSaved \in BOOLEAN
  /\ activeSession \in Sessions \cup {NoneSession}
  /\ activeConfig \in Configs \cup {"None"}
  /\ createSpans \in BOOLEAN
  /\ sdkMode \in SdkModes
  /\ connectInstalled \in BOOLEAN
  /\ interceptorSession \in Sessions \cup {NoneSession}
  /\ interceptorDepth \in 0..1

InstrumentedImpliesPatched ==
  instrumented => /\ patched /\ originalsSaved

NoStackedConnectInterceptors ==
  interceptorDepth <= 1

ConnectOwnership ==
  connectInstalled =>
    /\ instrumented
    /\ activeSession = ConnectSession
    /\ interceptorSession = ConnectSession
    /\ interceptorDepth = 1
    /\ sdkMode = "connect"

NoConnectStateWhenRemoved ==
  ~connectInstalled => /\ interceptorSession = NoneSession /\ interceptorDepth = 0

Spec == Init /\ [][Next]_vars

====
