# TLA+ Assessment: otel-spark-listener

Formal specification analysis of the otel-spark-listener codebase (JVM + Python),
identifying components that would benefit from TLA+ modeling, candidate invariants,
and concrete spec sketches for the highest-risk state machines.

## Contents

| File | Description |
|------|-------------|
| [assessment.md](assessment.md) | Full assessment: component inventory, risk ranking, candidate invariants |
| [SpanLifecycle.tla](SpanLifecycle.tla) | TLA+ spec: span creation, tracking, export, and cleanup |
| [ShutdownOrdering.tla](ShutdownOrdering.tla) | TLA+ spec: multi-component shutdown sequencing |
| [ExecutorSpanTransfer.tla](ExecutorSpanTransfer.tla) | TLA+ spec: executor-to-driver span RPC with backpressure |
| [PythonInstrumentation.tla](PythonInstrumentation.tla) | TLA+ spec: Python double-instrumentation guard |

## How to use

1. Install the [TLA+ Toolbox](https://lamport.azurewebsites.net/tla/toolbox.html) or
   [VS Code TLA+ extension](https://marketplace.visualstudio.com/items?itemName=alygin.vscode-tlaplus)
2. Open any `.tla` file
3. Create a model with the suggested configuration in each spec's header comment
4. Run TLC model checker
