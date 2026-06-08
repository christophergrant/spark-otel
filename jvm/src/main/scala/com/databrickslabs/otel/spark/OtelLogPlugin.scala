package com.databrickslabs.otel.spark

import io.opentelemetry.sdk.logs.SdkLoggerProvider
import io.opentelemetry.sdk.logs.`export`.BatchLogRecordProcessor
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.api.common.Attributes
import org.apache.logging.log4j.Level
import org.apache.spark.SparkContext
import org.apache.spark.api.plugin.{DriverPlugin, ExecutorPlugin, PluginContext, SparkPlugin}

import com.databrickslabs.otel.spark.auth.AuthHeaderProvider
import com.databrickslabs.otel.spark.databricks.DatabricksDetector
import com.databrickslabs.otel.spark.executor.{ExecutorAuthPropagation, PluginAuthResolver}
import com.databrickslabs.otel.spark.metrics.LoggingExporters
import com.databrickslabs.otel.spark.trace.{TraceContextCache, TraceContextRegistry, TraceContextRequest, TraceContextResponse}

import java.time.Duration
import java.util
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._

/**
 * SparkPlugin that installs a Log4j2 → OTel appender on both driver and executors.
 *
 * Captures all WARN+ Spark framework logs (executor OOMs, shuffle errors, GC
 * warnings, AQE decisions, etc.) and exports them via OTLP.
 *
 * **Driver**: Uses the shared [[OtelHolder]] logger (populated by
 * [[OtelEventProcessor.onApplicationStart]]), so driver logs land in the same
 * pipeline as all other OTel signals.
 *
 * **Executor**: Initializes a lightweight standalone [[SdkLoggerProvider]] with
 * its own exporter, since executors don't have access to the driver's
 * OtelHolder. Executor logs go to the same endpoint or streaming connector,
 * tagged with executor ID and hostname.
 *
 * Activation: `spark.plugins=com.databrickslabs.otel.spark.OtelLogPlugin`
 * (can be comma-joined with HostMetricsPlugin)
 */
class OtelLogPlugin extends SparkPlugin {
  override def driverPlugin(): DriverPlugin = new OtelLogDriverPlugin()
  override def executorPlugin(): ExecutorPlugin = new OtelLogExecutorPlugin()
}

private class OtelLogDriverPlugin extends DriverPlugin with org.apache.spark.internal.Logging {

  @volatile private var appender: OtelLog4jAppender = _
  @volatile private var loggerProvider: SdkLoggerProvider = _
  private val flushRegistrationId = s"driver-log-plugin-${System.identityHashCode(this)}"

  override def init(sc: SparkContext, pluginContext: PluginContext): util.Map[String, String] = {
    val config = ListenerConfig.fromSparkConf(pluginContext.conf())
    if (!config.logsEnabled || !config.logForwardingEnabled) return util.Collections.emptyMap()

    val conf = pluginContext.conf()
    val isDatabricks = DatabricksDetector.isDatabricks(conf)

    val effectiveEndpoint = DatabricksDetector.resolveEffectiveEndpoint(config, conf)

    // Driver log forwarding gets its own provider so root Log4j traffic cannot
    // starve the shared structured-log pipeline used by task/QEL/application logs.
    val level = Level.toLevel(config.logLevel, Level.WARN)
    val resourceBuilder = Attributes.builder()
      .put("service.name", config.serviceName)
    config.customAttributes.foreach { case (k, v) => resourceBuilder.put(k, v) }
    Option(sc.sparkUser).map(_.trim).filter(_.nonEmpty).foreach(user => resourceBuilder.put("spark.user", user))
    if (isDatabricks) {
      DatabricksDetector.addResourceAttributes(conf, resourceBuilder)
    }
    val auth = PluginAuthResolver.resolve(
      endpoint = effectiveEndpoint,
      staticToken = config.authToken,
      oauthClientId = config.authClientId,
      oauthClientSecret = config.authClientSecret,
      oauthTokenUrl = config.authTokenUrl,
      oauthScopes = config.authScopes,
      context = "Driver log exporter",
      warn = msg => logWarning(msg)
    )
    val logExporter = new LoggingExporters.Logs(
      OtelExporterFactory.buildLogExporter(config, effectiveEndpoint, auth)
    )
    loggerProvider = SdkLoggerProvider.builder()
      .setResource(Resource.create(resourceBuilder.build()))
      .addLogRecordProcessor(
        BatchLogRecordProcessor.builder(logExporter)
          .setScheduleDelay(Duration.ofMillis(config.effectiveLogBspScheduleDelayMs))
          .setExporterTimeout(Duration.ofMillis(config.bspExportTimeoutMs))
          .setMaxQueueSize(config.effectiveLogBspMaxQueueSize)
          .build()
      )
      .build()
    appender = OtelLog4jAppender.install(level)
    appender.setLogger(loggerProvider.get("com.databrickslabs.otel.spark.log4j"))
    OtelLogFlushRegistry.register(flushRegistrationId, () => flushLoggerProvider("driver log forwarding"))

    // Pass resolved config to executors via extraConf
    val extraConf = new util.HashMap[String, String]()
    extraConf.put("endpoint", effectiveEndpoint)
    extraConf.put("serviceName", config.serviceName)
    extraConf.put("logsEnabled", config.logsEnabled.toString)
    extraConf.put("logForwardingEnabled", config.logForwardingEnabled.toString)
    extraConf.put("logLevel", config.logLevel)
    extraConf.put("isDatabricks", isDatabricks.toString)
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
    extraConf.put("logBspScheduleDelayMs", config.effectiveLogBspScheduleDelayMs.toString)
    extraConf.put("logBspExportTimeoutMs", config.bspExportTimeoutMs.toString)
    extraConf.put("logBspMaxQueueSize", config.effectiveLogBspMaxQueueSize.toString)

    // SECURITY BOUNDARY: Spark plugin extraConf is serialized and visible on executors.
    // Propagation is explicit opt-in; default is to avoid copying secrets into executor configs.
    val workspaceOtlpEndpoint = isDatabricks && DatabricksDetector.isWorkspaceOtlpEndpoint(conf, effectiveEndpoint)
    if (config.executorSecretPropagationEnabled) {
      config.authToken.foreach(extraConf.put("authToken", _))
      if (ExecutorAuthPropagation.shouldPropagateOAuthCredentials(config, workspaceOtlpEndpoint, needsDirectExport = true)) {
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
      config, needsDirectExport = true, context = "log", warn = logWarning(_)
    )

    // Headers
    if (config.headers.nonEmpty) {
      extraConf.put("headers", HeaderCodec.encode(config.headers))
    }
    config.customAttributes.foreach { case (k, v) => extraConf.put(s"resource.$k", v) }
    Option(sc.sparkUser).map(_.trim).filter(_.nonEmpty).foreach(extraConf.put("resource.spark.user", _))
    if (isDatabricks) {
      val builder = Attributes.builder()
      DatabricksDetector.addResourceAttributes(conf, builder)
      builder.build().forEach { (key, value) =>
        extraConf.put(s"resource.${key.getKey}", String.valueOf(value))
      }
    }
    config.databricksLogsTable.foreach(extraConf.put("databricksLogsTable", _))

    if (Option(extraConf.get("authToken")).exists(_.nonEmpty) || Option(extraConf.get("authClientSecret")).exists(_.nonEmpty)) {
      logInfo(
        "WARNING: OTel log plugin is passing auth credentials to executors via Spark plugin extraConf. " +
          "Treat executor configs and logs as sensitive."
      )
    }
    logDebug(s"OtelLogPlugin executor extraConf (redacted): ${ExecutorAuthPropagation.redactSensitive(extraConf)}")

    extraConf
  }

  override def receive(message: Any): AnyRef = message match {
    case req: TraceContextRequest =>
      val tp = TraceContextRegistry.get(req.stageId, req.attemptId).orNull
      TraceContextResponse(tp)
    case _ => null
  }

  override def shutdown(): Unit = {
    OtelLogFlushRegistry.unregister(flushRegistrationId)
    if (appender != null) {
      OtelLog4jAppender.remove(appender)
    }
    if (loggerProvider != null) {
      flushLoggerProvider("driver log forwarding")
      loggerProvider.close()
    }
  }

  private def flushLoggerProvider(label: String): Unit = {
    val flushTimeoutMs = 30000L
    val result = loggerProvider.forceFlush()
    result.join(flushTimeoutMs, TimeUnit.MILLISECONDS)
    if (!(result.isDone && result.isSuccess)) {
      logWarning(s"Timed out waiting ${flushTimeoutMs}ms for $label flush; forwarded logs may be stale.")
    }
  }

}

private class OtelLogExecutorPlugin extends ExecutorPlugin with org.apache.spark.internal.Logging {

  @volatile private var loggerProvider: SdkLoggerProvider = _
  @volatile private var appender: OtelLog4jAppender = _

  override def init(ctx: PluginContext, extraConf: util.Map[String, String]): Unit = {
    if (extraConf == null || extraConf.isEmpty) return
    if (extraConf.get("logsEnabled") != "true") return
    if (extraConf.get("logForwardingEnabled") != "true") return

    val endpoint = Option(extraConf.get("endpoint")).getOrElse("")
    val connector = OtelExporterFactory.connectorFromExtraConf(extraConf)
    val hasStreamingConfig = Option(extraConf.get(ExporterConfigKeys.ExtraConfZerobusServerEndpoint)).exists(_.nonEmpty)
    if (connector == ExporterConnector.Unary && (endpoint.isEmpty || endpoint == "http://localhost:4318")) return
    if (connector == ExporterConnector.StreamingGrpc && !hasStreamingConfig) return

    // Guarded by config checks above so we avoid extra work when log forwarding is disabled.
    if (!TraceContextCache.isInitialized) TraceContextCache.init(ctx)

    val serviceName = Option(extraConf.get("serviceName")).getOrElse("spark")
    val isDatabricks = extraConf.get("isDatabricks") == "true"

    // Build a standalone LoggerProvider for this executor
    val resourceBuilder = Attributes.builder()
      .put("service.name", serviceName)
      .put("spark.executor.id", ctx.executorID())
    extraConf.asScala.foreach { case (k, v) =>
      if (k.startsWith("resource.")) {
        resourceBuilder.put(k.stripPrefix("resource."), v)
      }
    }
    val resource = Resource.create(resourceBuilder.build())

    // Resolve auth from driver-provided credentials when using the unary exporters.
    val auth: Option[AuthHeaderProvider] =
      if (connector == ExporterConnector.Unary)
        resolveExecutorAuth(ctx, extraConf, endpoint)
      else
        None

    val logExporter = OtelExporterFactory.buildLogExporter(extraConf, endpoint, auth)
    val bspScheduleDelay = Option(extraConf.get("logBspScheduleDelayMs")).map(_.toLong).getOrElse(5000L)
    val bspExportTimeout = Option(extraConf.get("logBspExportTimeoutMs")).map(_.toLong).getOrElse(30000L)
    val bspMaxQueueSize = Option(extraConf.get("logBspMaxQueueSize")).map(_.toInt).getOrElse(2048)

    loggerProvider = SdkLoggerProvider.builder()
      .setResource(resource)
      .addLogRecordProcessor(
        BatchLogRecordProcessor.builder(logExporter)
          .setScheduleDelay(Duration.ofMillis(bspScheduleDelay))
          .setExporterTimeout(Duration.ofMillis(bspExportTimeout))
          .setMaxQueueSize(bspMaxQueueSize)
          .build()
      )
      .build()

    val logger = loggerProvider.get("com.databrickslabs.otel.spark")

    val logLevel = Option(extraConf.get("logLevel")).getOrElse("WARN")
    val level = Level.toLevel(logLevel, Level.WARN)
    appender = OtelLog4jAppender.install(level)
    appender.setLogger(logger)

    logInfo(s"Executor ${ctx.executorID()} log forwarding started ($level+, connector=$connector)")
  }

  private def resolveExecutorAuth(
      ctx: PluginContext,
      extraConf: util.Map[String, String],
      endpoint: String
  ): Option[AuthHeaderProvider] = {
    val config = ListenerConfig.fromSparkConf(ctx.conf())
    PluginAuthResolver.resolve(
      endpoint = endpoint,
      staticToken = Option(extraConf.get("authToken")).orElse(config.authToken),
      oauthClientId = Option(extraConf.get("authClientId")).orElse(config.authClientId),
      oauthClientSecret = Option(extraConf.get("authClientSecret")).orElse(config.authClientSecret),
      oauthTokenUrl = Option(extraConf.get("authTokenUrl")).orElse(config.authTokenUrl),
      oauthScopes = Option(extraConf.get("authScopes")).filter(_.trim.nonEmpty).getOrElse(config.authScopes),
      context = "Executor log exporter",
      warn = msg => logWarning(msg)
    )
  }

  override def shutdown(): Unit = {
    if (appender != null) {
      OtelLog4jAppender.remove(appender)
    }
    if (loggerProvider != null) {
      val flushTimeoutMs = 30000L
      val result = loggerProvider.forceFlush()
      result.join(flushTimeoutMs, TimeUnit.MILLISECONDS)
      if (!(result.isDone && result.isSuccess)) {
        logWarning(s"Timed out waiting ${flushTimeoutMs}ms for executor log forwarding flush; forwarded logs may be stale.")
      }
      loggerProvider.close()
    }
  }
}

private[spark] object OtelLogFlushRegistry {
  private val hooks = new java.util.concurrent.ConcurrentHashMap[String, Runnable]()

  def register(id: String, hook: Runnable): Unit = hooks.put(id, hook)

  def unregister(id: String): Unit = hooks.remove(id)

  def forceFlush(): Unit = hooks.values().asScala.foreach(_.run())
}
