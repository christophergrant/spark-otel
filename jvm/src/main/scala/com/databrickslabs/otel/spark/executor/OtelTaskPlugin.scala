package com.databrickslabs.otel.spark.executor

import com.databrickslabs.otel.spark.{ExporterConfigKeys, ExporterConnector, HeaderCodec, ListenerConfig, OtelExporterFactory}
import com.databrickslabs.otel.spark.auth.AuthHeaderProvider
import com.databrickslabs.otel.spark.databricks.DatabricksDetector
import com.databrickslabs.otel.spark.metrics.{DebugMetricsRegistry, LoggingExporters}
import com.databrickslabs.otel.spark.task.TaskAttributes
import com.databrickslabs.otel.spark.trace.{SpanBatchMessage, TraceContextCache, TraceContextRegistry, TraceContextRequest, TraceContextResponse}
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.{Span, StatusCode, Tracer}
import io.opentelemetry.context.{Context, Scope}
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.`export`.PeriodicMetricReader
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.`export`.{BatchSpanProcessor, SpanExporter}
import org.apache.spark.{SparkContext, TaskContext, TaskFailedReason}
import org.apache.spark.api.plugin.{DriverPlugin, ExecutorPlugin, PluginContext, SparkPlugin}

import java.time.Duration
import java.util
import scala.jdk.CollectionConverters._

/**
 * SparkPlugin that creates real executor-side task spans with accurate wall-clock timing.
 *
 * Uses Spark's ExecutorPlugin.onTaskStart/onTaskSucceeded/onTaskFailed callbacks
 * to create spans on the actual executor JVM where tasks run. Task spans are parented
 * under stage spans via the same RPC mechanism used by OtelLogPlugin.
 *
 * Activation: `spark.plugins=com.databrickslabs.otel.spark.executor.OtelTaskPlugin`
 * Also requires: `spark.otel.executor.spans.enabled=true`
 */
class OtelTaskPlugin extends SparkPlugin {
  override def driverPlugin(): DriverPlugin = new TaskDriverPlugin()
  override def executorPlugin(): ExecutorPlugin = new TaskExecutorPlugin()
}

/**
 * Driver-side component: resolves config and passes it to executors via extraConf.
 * Also handles trace context RPC requests from executors.
 */
private class TaskDriverPlugin extends DriverPlugin with org.apache.spark.internal.Logging {

  @volatile private var receiver: DriverSpanReceiver = _
  @volatile private var debugMeterProvider: SdkMeterProvider = _

  override def init(sc: SparkContext, pluginContext: PluginContext): util.Map[String, String] = {
    val config = ListenerConfig.fromSparkConf(pluginContext.conf())
    if (!config.executorSpansEnabled) return util.Collections.emptyMap()

    val conf = pluginContext.conf()
    val isDatabricks = DatabricksDetector.isDatabricks(conf)
    val transport = config.executorTransport

    val effectiveEndpoint = DatabricksDetector.resolveEffectiveEndpoint(config, conf)

    val extraConf = new util.HashMap[String, String]()
    extraConf.put("endpoint", effectiveEndpoint)
    extraConf.put("serviceName", config.serviceName)
    extraConf.put("isDatabricks", isDatabricks.toString)
    extraConf.put("taskMode", config.taskMode.toString)
    extraConf.put("tracesEnabled", config.tracesEnabled.toString)
    extraConf.put("spansTransport", transport)
    extraConf.put("protocol", config.protocol)
    extraConf.put(ExporterConfigKeys.ExtraConfConnector, config.exporterConnector.toString)
    extraConf.put(ExporterConfigKeys.ExtraConfZerobusMaxInflight, config.zerobusMaxInflight.toString)
    extraConf.put(ExporterConfigKeys.ExtraConfZerobusRecovery, config.zerobusRecovery.toString)
    config.fanoutEndpoint.foreach(extraConf.put(ExporterConfigKeys.ExtraConfFanoutEndpoint, _))
    if (config.fanoutProtocol.nonEmpty) {
      extraConf.put(ExporterConfigKeys.ExtraConfFanoutProtocol, config.fanoutProtocol)
    }
    if (config.fanoutHeaders.nonEmpty) {
      extraConf.put(ExporterConfigKeys.ExtraConfFanoutHeaders, HeaderCodec.encode(config.fanoutHeaders))
    }
    config.zerobusServerEndpoint.foreach(extraConf.put(ExporterConfigKeys.ExtraConfZerobusServerEndpoint, _))
    config.zerobusWorkspaceEndpoint
      .orElse(OtelExporterFactory.deriveWorkspaceEndpoint(effectiveEndpoint))
      .foreach(extraConf.put(ExporterConfigKeys.ExtraConfZerobusWorkspaceEndpoint, _))

    // SECURITY BOUNDARY: Spark plugin extraConf is serialized and visible on executors.
    // Propagation is explicit opt-in; default is to avoid copying secrets into executor configs.
    val workspaceOtlpEndpoint = isDatabricks && DatabricksDetector.isWorkspaceOtlpEndpoint(conf, effectiveEndpoint)
    val needsExecutorDirectExport = ExecutorAuthPropagation.taskNeedsDirectExport(config)
    if (config.executorSecretPropagationEnabled) {
      config.authToken.foreach(extraConf.put("authToken", _))
      // Direct executor exports require explicit credentials when they need to talk to OTLP themselves.
      if (ExecutorAuthPropagation.shouldPropagateOAuthCredentials(config, workspaceOtlpEndpoint, needsExecutorDirectExport)) {
        config.authClientId.foreach(extraConf.put("authClientId", _))
        config.authClientSecret.foreach(extraConf.put("authClientSecret", _))
        config.authTokenUrl.foreach(extraConf.put("authTokenUrl", _))
        extraConf.put("authScopes", config.authScopes)
      } else if (ExecutorAuthPropagation.hasExplicitOAuthCredentials(config)) {
        logInfo(
          "Databricks workspace OTLP endpoint detected and executors are not exporting directly: " +
            "executor OAuth client credentials will not be propagated."
        )
      }
    } else if (config.authToken.isDefined || config.authClientId.isDefined || config.authClientSecret.isDefined) {
      logInfo("spark.otel.executor.propagate.secrets=false — explicit executor auth credentials are not propagated.")
    }
    ExecutorAuthPropagation.warnOrFailOnSecretPropagation(
      config, needsExecutorDirectExport, context = "task", warn = logWarning(_)
    )

    // UC tables for direct exporters
    config.databricksTracesTable.foreach(extraConf.put("databricksTracesTable", _))
    config.databricksMetricsTable.foreach(extraConf.put("databricksMetricsTable", _))

    // DriverSpanReceiver queue size
    extraConf.put("executorSpanQueueSize", config.executorSpanQueueSize.toString)

    // Debug metrics flag
    extraConf.put("debugMetricsEnabled", config.debugMetricsEnabled.toString)
    extraConf.put("rpcOmitZeros", config.executorRpcOmitZeros.toString)
    extraConf.put("metricReaderIntervalMs", config.metricReaderIntervalMs.toString)

    // Exporter tuning
    extraConf.put("exporterTimeoutMs", config.exporterTimeoutMs.toString)
    extraConf.put("bspScheduleDelayMs", config.bspScheduleDelayMs.toString)
    extraConf.put("bspExportTimeoutMs", config.bspExportTimeoutMs.toString)
    extraConf.put("bspMaxQueueSize", config.bspMaxQueueSize.toString)

    // Pass static headers
    if (config.headers.nonEmpty) {
      extraConf.put("headers", HeaderCodec.encode(config.headers))
    }

    // Pass custom resource attributes so executor spans match driver spans
    config.customAttributes.foreach { case (k, v) => extraConf.put(s"resource.$k", v) }
    Option(sc.sparkUser).map(_.trim).filter(_.nonEmpty).foreach(extraConf.put("resource.spark.user", _))

    // Pass Databricks resource attributes for executor spans
    if (isDatabricks) {
      val builder = io.opentelemetry.api.common.Attributes.builder()
      DatabricksDetector.addResourceAttributes(conf, builder)
      builder.build().forEach { (key, value) =>
        extraConf.put(s"resource.${key.getKey}", String.valueOf(value))
      }
    }

    // When driver_rpc: build exporter on driver, create DriverSpanReceiver
    if (transport == "driver_rpc") {
      val spanExporter = buildDriverSpanExporter(config, effectiveEndpoint)
      val resourceBuilder = Attributes.builder().put("service.name", config.serviceName)
      config.customAttributes.foreach { case (k, v) => resourceBuilder.put(k, v) }
      Option(sc.sparkUser).map(_.trim).filter(_.nonEmpty).foreach(user => resourceBuilder.put("spark.user", user))
      if (isDatabricks) {
        val attrBuilder = Attributes.builder()
        DatabricksDetector.addResourceAttributes(conf, attrBuilder)
        attrBuilder.build().forEach { (key, value) =>
          resourceBuilder.put(key.getKey, String.valueOf(value))
        }
      }
      val baseResource = Resource.create(resourceBuilder.build())
      val debugRegistry = if (config.debugMetricsEnabled) {
        val mp = buildDriverMeterProvider(config, effectiveEndpoint)
        debugMeterProvider = mp
        new DebugMetricsRegistry(mp.get("com.databrickslabs.otel.spark"))
      } else null
      receiver = new DriverSpanReceiver(
        spanExporter,
        baseResource,
        maxQueueSize = config.executorSpanQueueSize,
        exporterTimeoutMs = config.exporterTimeoutMs,
        debugMetrics = debugRegistry
      )
      logInfo(
        s"TaskDriverPlugin initialized with driver_rpc transport — connector=${config.exporterConnector} endpoint=$effectiveEndpoint"
      )
    } else {
      logInfo(
        s"TaskDriverPlugin initialized with direct transport — connector=${config.exporterConnector} endpoint=$effectiveEndpoint"
      )
    }

    if (Option(extraConf.get("authToken")).exists(_.nonEmpty) || Option(extraConf.get("authClientSecret")).exists(_.nonEmpty)) {
      logInfo(
        "WARNING: OTel task plugin is passing auth credentials to executors via Spark plugin extraConf. " +
          "Treat executor configs and logs as sensitive."
      )
    }
    logDebug(s"TaskDriverPlugin executor extraConf (redacted): ${ExecutorAuthPropagation.redactSensitive(extraConf)}")

    extraConf
  }

  private def buildDriverSpanExporter(
      config: ListenerConfig,
      endpoint: String
  ): SpanExporter = {
    val auth =
      if (config.exporterConnector == ExporterConnector.Unary)
        PluginAuthResolver.resolve(
          endpoint = endpoint,
          staticToken = config.authToken,
          oauthClientId = config.authClientId,
          oauthClientSecret = config.authClientSecret,
          oauthTokenUrl = config.authTokenUrl,
          oauthScopes = config.authScopes,
          context = "Driver span exporter",
          warn = msg => logWarning(msg)
        )
      else
        None

    new LoggingExporters.Spans(
      OtelExporterFactory.buildSpanExporter(config, endpoint, auth)
    )
  }

  private def buildDriverMeterProvider(
      config: ListenerConfig,
      endpoint: String
  ): SdkMeterProvider = {
    val auth =
      if (config.exporterConnector == ExporterConnector.Unary)
        PluginAuthResolver.resolve(
          endpoint = endpoint,
          staticToken = config.authToken,
          oauthClientId = config.authClientId,
          oauthClientSecret = config.authClientSecret,
          oauthTokenUrl = config.authTokenUrl,
          oauthScopes = config.authScopes,
          context = "Driver debug-metrics exporter",
          warn = msg => logWarning(msg)
        )
      else
        None

    val metricExporter = new LoggingExporters.Metrics(
      OtelExporterFactory.buildMetricExporter(config, endpoint, auth)
    )

    SdkMeterProvider.builder()
      .registerMetricReader(
        PeriodicMetricReader.builder(metricExporter)
          .setInterval(Duration.ofMillis(config.metricReaderIntervalMs))
          .build()
      )
      .build()
  }

  override def receive(message: Any): AnyRef = message match {
    case req: TraceContextRequest =>
      val tp = TraceContextRegistry.get(req.stageId, req.attemptId).orNull
      TraceContextResponse(tp)
    case msg: SpanBatchMessage if receiver != null =>
      receiver.enqueue(msg)
      null
    case _ => null
  }

  override def shutdown(): Unit = {
    if (receiver != null) {
      receiver.flush()
      receiver.shutdown()
    }
    if (debugMeterProvider != null) {
      debugMeterProvider.forceFlush()
      debugMeterProvider.close()
    }
  }

}

/**
 * Executor-side component: creates real task spans using OTel SDK.
 * Each task gets a span parented under the stage span (fetched via RPC).
 */
private class TaskExecutorPlugin extends ExecutorPlugin with org.apache.spark.internal.Logging {

  @volatile private var tracer: Tracer = _
  @volatile private var tracerProvider: SdkTracerProvider = _
  @volatile private var debugMeterProvider: SdkMeterProvider = _
  @volatile private var executorId: String = _
  @volatile private var enabled: Boolean = false
  @volatile private var omitZeros: Boolean = true

  // ThreadLocal for the active task span and scope (tasks run on dedicated threads)
  private val activeSpan = new ThreadLocal[Span]()
  private val activeScope = new ThreadLocal[Scope]()

  override def init(ctx: PluginContext, extraConf: util.Map[String, String]): Unit = {
    if (extraConf == null || extraConf.isEmpty) return
    if (extraConf.get("tracesEnabled") != "true") return

    val endpoint = Option(extraConf.get("endpoint")).getOrElse("")
    val transport = Option(extraConf.get("spansTransport")).getOrElse("driver_rpc")
    val connector = OtelExporterFactory.connectorFromExtraConf(extraConf)
    val hasStreamingConfig = Option(extraConf.get(ExporterConfigKeys.ExtraConfZerobusServerEndpoint)).exists(_.nonEmpty)
    val debugMetricsEnabled = Option(extraConf.get("debugMetricsEnabled")).contains("true")
    val requiresDirectExportConfig = transport != "driver_rpc" || debugMetricsEnabled

    if (requiresDirectExportConfig) {
      if (connector == ExporterConnector.Unary && (endpoint.isEmpty || endpoint == "http://localhost:4318")) return
      if (connector == ExporterConnector.StreamingGrpc && !hasStreamingConfig) return
    }

    // Init trace context cache for stage context RPC (guard: first caller wins)
    if (!TraceContextCache.isInitialized) TraceContextCache.init(ctx)

    val serviceName = Option(extraConf.get("serviceName")).getOrElse("spark")

    // Build resource with driver-forwarded attributes so executor spans match driver spans
    val resourceBuilder = Attributes.builder()
      .put("service.name", serviceName)
      .put("spark.executor.id", ctx.executorID())
    extraConf.asScala.foreach { case (k, v) =>
      if (k.startsWith("resource.")) {
        resourceBuilder.put(k.stripPrefix("resource."), v)
      }
    }
    val resource = Resource.create(resourceBuilder.build())

    val bspScheduleDelay = Option(extraConf.get("bspScheduleDelayMs")).map(_.toLong).getOrElse(5000L)
    val bspExportTimeout = Option(extraConf.get("bspExportTimeoutMs")).map(_.toLong).getOrElse(30000L)
    val bspMaxQueueSize = Option(extraConf.get("bspMaxQueueSize")).map(_.toInt).getOrElse(2048)

    // Create debug metrics registry if enabled
    val debugRegistry: DebugMetricsRegistry = if (debugMetricsEnabled) {
      val isDatabricksEnv = extraConf.get("isDatabricks") == "true"
      val mp = buildExecutorMeterProvider(ctx, extraConf, endpoint, isDatabricksEnv)
      debugMeterProvider = mp
      new DebugMetricsRegistry(mp.get("com.databrickslabs.otel.spark"))
    } else null

    // Choose exporter based on transport mode
    val spanExporter: SpanExporter = if (transport == "driver_rpc") {
      new RpcSpanExporter(ctx, ctx.executorID(), debugRegistry)
    } else {
      buildDirectExporter(ctx, extraConf, endpoint)
    }

    tracerProvider = SdkTracerProvider.builder()
      .setResource(resource)
      .addSpanProcessor(
        BatchSpanProcessor.builder(spanExporter)
          .setScheduleDelay(Duration.ofMillis(bspScheduleDelay))
          .setExporterTimeout(Duration.ofMillis(bspExportTimeout))
          .setMaxQueueSize(bspMaxQueueSize)
          .build()
      )
      .build()

    tracer = tracerProvider.get("com.databrickslabs.otel.spark", "0.2.0")
    executorId = ctx.executorID()
    omitZeros = Option(extraConf.get("rpcOmitZeros")).forall(_ != "false")  // default true
    enabled = true

    logInfo(
      s"Executor $executorId task spans started — transport=$transport connector=$connector endpoint=$endpoint"
    )
  }

  private def buildDirectExporter(
      ctx: PluginContext,
      extraConf: util.Map[String, String],
      endpoint: String
  ): SpanExporter = {
    val isDatabricks = extraConf.get("isDatabricks") == "true"
    val connector = OtelExporterFactory.connectorFromExtraConf(extraConf)
    val auth: Option[AuthHeaderProvider] =
      if (connector == ExporterConnector.Unary)
        resolveExecutorAuth(ctx, extraConf)
      else
        None

    new LoggingExporters.Spans(
      OtelExporterFactory.buildSpanExporter(extraConf, endpoint, auth)
    )
  }

  private def buildExecutorMeterProvider(
      ctx: PluginContext,
      extraConf: util.Map[String, String],
      endpoint: String,
      isDatabricks: Boolean
  ): SdkMeterProvider = {
    val connector = OtelExporterFactory.connectorFromExtraConf(extraConf)
    val auth: Option[AuthHeaderProvider] =
      if (connector == ExporterConnector.Unary)
        resolveExecutorAuth(ctx, extraConf)
      else
        None
    val interval = Duration.ofMillis(Option(extraConf.get("metricReaderIntervalMs")).map(_.toLong).getOrElse(60000L))

    val metricExporter = new LoggingExporters.Metrics(
      OtelExporterFactory.buildMetricExporter(extraConf, endpoint, auth)
    )

    SdkMeterProvider.builder()
      .registerMetricReader(
        PeriodicMetricReader.builder(metricExporter)
          .setInterval(interval)
          .build()
      )
      .build()
  }

  override def onTaskStart(): Unit = {
    if (!enabled) return
    val tc = TaskContext.get()
    if (tc == null) return

    val stageCtx = TraceContextCache
      .getContext(tc.stageId(), tc.stageAttemptNumber())
      .getOrElse(Context.current())

    val span = tracer
      .spanBuilder("spark.task")
      .setParent(stageCtx)
      .setAttribute("spark.stage.id", tc.stageId().toLong)
      .setAttribute("spark.partition.id", tc.partitionId().toLong)
      .setAttribute("spark.task.attempt.id", tc.taskAttemptId())
      .startSpan()
      // spark.executor.id is on the Resource (set by DriverSpanReceiver from
      // SpanBatchMessage.executorId) — no need to duplicate as a span attribute.

    activeSpan.set(span)
    activeScope.set(span.makeCurrent())
  }

  override def onTaskSucceeded(): Unit = {
    if (!enabled) return
    val span = activeSpan.get()
    if (span == null) return

    addTaskMetrics(span)
    span.setStatus(StatusCode.OK)
    closeSpanAndScope()
  }

  override def onTaskFailed(failureReason: TaskFailedReason): Unit = {
    if (!enabled) return
    val span = activeSpan.get()
    if (span == null) return

    addTaskMetrics(span)
    val reason = if (failureReason != null) failureReason.toErrorString else "Task failed"
    span.setStatus(StatusCode.ERROR, reason)
    closeSpanAndScope()
  }

  private def addTaskMetrics(span: Span): Unit = {
    val tc = TaskContext.get()
    if (tc == null) return
    val metrics = tc.taskMetrics()
    if (metrics == null) return

    // When omitZeros is true, skip zero-value metrics to reduce RPC wire size.
    // The driver defaults missing metrics to 0 on reconstruction.
    def setIfNonZero(key: String, value: Long): Unit =
      if (!omitZeros || value != 0L) span.setAttribute(key, value)

    setIfNonZero("spark.task.shuffle.read.bytes", metrics.shuffleReadMetrics.totalBytesRead)
    setIfNonZero("spark.task.shuffle.write.bytes", metrics.shuffleWriteMetrics.bytesWritten)
    setIfNonZero("spark.task.input.bytes", metrics.inputMetrics.bytesRead)
    setIfNonZero("spark.task.output.bytes", metrics.outputMetrics.bytesWritten)
    setIfNonZero("spark.task.disk_bytes_spilled", metrics.diskBytesSpilled)
    setIfNonZero("spark.task.memory_bytes_spilled", metrics.memoryBytesSpilled)
    setIfNonZero("spark.task.jvm_gc_time_ms", metrics.jvmGCTime)
    setIfNonZero("spark.task.peak_execution_memory", metrics.peakExecutionMemory)
  }

  private def closeSpanAndScope(): Unit = {
    val scope = activeScope.get()
    if (scope != null) {
      scope.close()
      activeScope.remove()
    }
    val span = activeSpan.get()
    if (span != null) {
      span.end()
      activeSpan.remove()
    }
  }

  private def resolveExecutorAuth(
      ctx: PluginContext,
      extraConf: util.Map[String, String]
  ): Option[AuthHeaderProvider] = {
    val config = ListenerConfig.fromSparkConf(ctx.conf())
    PluginAuthResolver.resolve(
      endpoint = extraConf.get("endpoint"),
      staticToken = Option(extraConf.get("authToken")).orElse(config.authToken),
      oauthClientId = Option(extraConf.get("authClientId")).orElse(config.authClientId),
      oauthClientSecret = Option(extraConf.get("authClientSecret")).orElse(config.authClientSecret),
      oauthTokenUrl = Option(extraConf.get("authTokenUrl")).orElse(config.authTokenUrl),
      oauthScopes = Option(extraConf.get("authScopes")).filter(_.trim.nonEmpty).getOrElse(config.authScopes),
      context = "Executor span exporter",
      warn = msg => logWarning(msg)
    )
  }

  override def shutdown(): Unit = {
    if (tracerProvider != null) {
      tracerProvider.forceFlush()
      tracerProvider.close()
    }
    if (debugMeterProvider != null) {
      debugMeterProvider.forceFlush()
      debugMeterProvider.close()
    }
  }
}
