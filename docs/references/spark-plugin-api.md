# Reference: Spark Plugin API

## SparkPlugin interface

```scala
trait SparkPlugin {
  def driverPlugin(): DriverPlugin
  def executorPlugin(): ExecutorPlugin
}
```

Activated via `spark.plugins=com.example.MyPlugin` (comma-separated for multiple).

## DriverPlugin

```scala
trait DriverPlugin {
  def init(sc: SparkContext, ctx: PluginContext): java.util.Map[String, String]
  def receive(message: Any): AnyRef
  def shutdown(): Unit
}
```

- `init` returns `extraConf` map passed to all executors
- `receive` handles RPC messages from executors (via `PluginContext.ask()`)
- Runs in the driver JVM

## ExecutorPlugin

```scala
trait ExecutorPlugin {
  def init(ctx: PluginContext, extraConf: java.util.Map[String, String]): Unit
  def onTaskStart(): Unit
  def onTaskSucceeded(): Unit
  def onTaskFailed(failureReason: TaskFailedReason): Unit
  def shutdown(): Unit
}
```

- `init` receives `extraConf` from driver
- Task callbacks run on the same thread as the task
- `PluginContext.ask(message)` sends RPC to driver's `receive()`
- `PluginContext.send(message)` sends fire-and-forget to driver

## Our plugins

| Plugin | Purpose | Activation |
|--------|---------|------------|
| `OtelLogPlugin` | Log4j → OTel forwarding (driver always; executor when forwarding is enabled) | `spark.plugins` (+ `spark.otel.log.forwarding.enabled=true` or `spark.otel.executor.transport=direct` for executors) |
| `HostMetricsPlugin` | /proc host metrics (driver + executor) | `spark.plugins` |
| `OtelTaskPlugin` | Executor-side task spans | `spark.plugins` + `spark.otel.executor.spans.enabled=true` |
