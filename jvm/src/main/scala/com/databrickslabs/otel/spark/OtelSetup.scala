package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.auth.{AuthHeaderProvider, DatabricksNativeAuthProvider, StaticTokenAuthProvider}
import com.databrickslabs.otel.spark.databricks.DatabricksDetector
import com.databrickslabs.otel.spark.metrics.{DebugMetricsRegistry, LoggingExporters}
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.api.logs.Logger
import io.opentelemetry.api.metrics.Meter
import io.opentelemetry.api.trace.Tracer
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.logs.SdkLoggerProvider
import io.opentelemetry.sdk.logs.`export`.BatchLogRecordProcessor
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.`export`.PeriodicMetricReader
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.`export`.BatchSpanProcessor

import java.time.Duration
import java.util.Collections
import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import org.apache.spark.internal.Logging

trait OtelSetup {
  def tracer: Tracer
  def meter: Meter
  def logger: Logger
  def debugMetrics: Option[DebugMetricsRegistry]
  def forceFlushLogs(): Unit
  def forceFlush(): Unit
  def shutdown(): Unit
}

object OtelSetup extends Logging {

  private val InstrumentationName = "com.databrickslabs.otel.spark"
  private val InstrumentationVersion = "0.1.0"
  private val shutdownSetups = Collections.newSetFromMap(new ConcurrentHashMap[OtelSetup, java.lang.Boolean]())
  private val shutdownDrainers = Collections.newSetFromMap(new ConcurrentHashMap[Runnable, java.lang.Boolean]())
  private val shutdownHookRegistered = new AtomicBoolean(false)

  def create(config: ListenerConfig, appName: String, appId: String): OtelSetup =
    createWithConf(config, appName, appId, sparkConf = None, sparkUser = None)

  /** Production entry point that also receives the SparkConf for Databricks attribute detection. */
  def createWithConf(
      config: ListenerConfig,
      appName: String,
      appId: String,
      sparkConf: Option[org.apache.spark.SparkConf],
      sparkUser: Option[String] = None
  ): OtelSetup = {
    val resourceBuilder = Attributes
      .builder()
      .put(AttributeKey.stringKey("service.name"), config.serviceName)
      .put("spark.app.name", appName)
      .put("spark.app.id", appId)
      .put("spark.otel.version", InstrumentationVersion)
    sparkUser.map(_.trim).filter(_.nonEmpty).foreach(user => resourceBuilder.put("spark.user", user))

    // Auto-detect Databricks environment from SparkConf
    sparkConf.foreach(DatabricksDetector.addResourceAttributes(_, resourceBuilder))

    config.customAttributes.foreach { case (k, v) => resourceBuilder.put(k, v) }
    // Skip Resource.getDefault to avoid telemetry.sdk.* attributes (always "java"/"opentelemetry").
    val resource = Resource.create(resourceBuilder.build())

    // Resolve endpoint: explicit config → Databricks auto-detect → default localhost
    val effectiveEndpoint = resolveEndpoint(config, sparkConf)

    // Unary exporters use the existing auth resolution path. Streaming exporters use
    // explicit client credentials directly in the Zerobus builder.
    val auth: Option[AuthHeaderProvider] =
      if (config.exporterConnector == ExporterConnector.Unary)
        resolveAuthForEndpoint(config, effectiveEndpoint, sparkConf)
      else
        None

    // Build meterProvider first so we can derive DebugMetricsRegistry for span/log exporters
    val meterProvider = if (config.metricsEnabled) {
      val metricExporter = new LoggingExporters.Metrics(
        OtelExporterFactory.buildMetricExporter(config, effectiveEndpoint, auth)
      )
      SdkMeterProvider
        .builder()
        .setResource(resource)
        .registerMetricReader(
          PeriodicMetricReader.builder(metricExporter)
            .setInterval(Duration.ofMillis(config.metricReaderIntervalMs))
            .build()
        )
        .build()
    } else {
      SdkMeterProvider.builder().setResource(resource).build()
    }

    // Health metrics are always-on when metrics are enabled — users need visibility
    // into dropped events and export failures without opt-in. The debug flag only
    // controls the more verbose instruments (RPC bytes, export latency histograms).
    val dbgMetrics: DebugMetricsRegistry =
      if (config.metricsEnabled)
        new DebugMetricsRegistry(meterProvider.get(InstrumentationName))
      else null

    val tracerProvider = try {
      if (config.tracesEnabled) {
        val spanExporter = new LoggingExporters.Spans(
          OtelExporterFactory.buildSpanExporter(config, effectiveEndpoint, auth),
          dbgMetrics
        )
        SdkTracerProvider
          .builder()
          .setResource(resource)
          .addSpanProcessor(
            BatchSpanProcessor.builder(spanExporter)
              .setScheduleDelay(Duration.ofMillis(config.bspScheduleDelayMs))
              .setExporterTimeout(Duration.ofMillis(config.bspExportTimeoutMs))
              .setMaxQueueSize(config.bspMaxQueueSize)
              .build()
          )
          .build()
      } else {
        SdkTracerProvider.builder().setResource(resource).build()
      }
    } catch { case e: Exception =>
      meterProvider.shutdown()
      throw e
    }

    val loggerProvider = try {
      if (config.logsEnabled) {
        if (config.taskLogsRequireLowLatency) {
          logInfo(
            s"Task logs enabled; tuning log batch processor for freshness " +
              s"(delay=${config.effectiveLogBspScheduleDelayMs}ms, queue=${config.effectiveLogBspMaxQueueSize})"
          )
        }
        val logExporter = new LoggingExporters.Logs(
          OtelExporterFactory.buildLogExporter(config, effectiveEndpoint, auth),
          dbgMetrics
        )
        SdkLoggerProvider
          .builder()
          .setResource(resource)
          .addLogRecordProcessor(
            BatchLogRecordProcessor.builder(logExporter)
              .setScheduleDelay(Duration.ofMillis(config.effectiveLogBspScheduleDelayMs))
              .setExporterTimeout(Duration.ofMillis(config.bspExportTimeoutMs))
              .setMaxQueueSize(config.effectiveLogBspMaxQueueSize)
              .build()
          )
          .build()
      } else {
        SdkLoggerProvider.builder().setResource(resource).build()
      }
    } catch { case e: Exception =>
      meterProvider.shutdown()
      tracerProvider.shutdown()
      throw e
    }
    val setup = fromSdk(
      tracerProvider,
      meterProvider,
      loggerProvider,
      Option(dbgMetrics),
      flushJoinTimeoutMs(config)
    )

    // Log startup success with configuration summary
    val enabledSignals = Seq(
      if (config.tracesEnabled) Some("traces") else None,
      if (config.metricsEnabled) Some("metrics") else None,
      if (config.logsEnabled) Some("logs") else None
    ).flatten.mkString(", ")
    val ucTables = Seq(
      config.databricksTracesTable.map(t => s"traces=$t"),
      config.databricksLogsTable.map(t => s"logs=$t"),
      config.databricksMetricsTable.map(t => s"metrics=$t")
    ).flatten
    val ucInfo = if (ucTables.nonEmpty) s" UC tables: ${ucTables.mkString(", ")}" else ""
    logInfo(
      s"OTel SDK initialized — connector=${config.exporterConnector} endpoint=$effectiveEndpoint protocol=${config.protocol} " +
        s"service=${config.serviceName} signals=[$enabledSignals]$ucInfo"
    )

    registerForShutdown(setup)

    setup
  }

  def forTesting(
      tracerProvider: SdkTracerProvider,
      meterProvider: SdkMeterProvider,
      loggerProvider: SdkLoggerProvider
  ): OtelSetup = fromSdk(tracerProvider, meterProvider, loggerProvider, None, flushTimeoutMs = 30000L)

  private[spark] def flushJoinTimeoutMs(config: ListenerConfig): Long =
    math.max(30000L, math.max(config.bspExportTimeoutMs, config.exporterTimeoutMs))

  /** Resolve the effective OTLP endpoint, auto-deriving from workspace URL on Databricks. */
  private def resolveEndpoint(config: ListenerConfig, sparkConf: Option[org.apache.spark.SparkConf]): String = {
    val effective = sparkConf.map(DatabricksDetector.resolveEffectiveEndpoint(config, _)).getOrElse(config.endpoint)
    if (effective != config.endpoint) logInfo(s"Auto-detected Databricks endpoint: $effective")
    effective
  }

  private[spark] def resolveAuthForEndpoint(
      config: ListenerConfig,
      effectiveEndpoint: String,
      sparkConf: Option[org.apache.spark.SparkConf]
  ): Option[AuthHeaderProvider] = {
    // 1. Explicit OAuth credentials
    (config.authClientId, config.authClientSecret) match {
      case (Some(clientId), Some(clientSecret)) =>
        try {
          val auth = AuthHeaderProvider.create(
            host = effectiveEndpoint,
            clientId = clientId,
            clientSecret = clientSecret,
            tokenUrl = config.authTokenUrl,
            scopes = config.authScopes
          )
          auth.validate()
          return Some(auth)
        } catch {
          case e: Exception =>
            val msg =
              s"OAuth token acquisition FAILED — telemetry will not be exported. " +
                s"Check spark.otel.auth.client.id/secret credentials. Error: ${e.getMessage}"
            if (config.authFailFast) throw new RuntimeException(msg, e)
            logError(msg)
            return None
        }
      case _ =>
    }

    // 2. Static bearer token
    config.authToken.foreach { token =>
      try {
        val auth = new StaticTokenAuthProvider(token)
        auth.validate()
        logInfo("Using static bearer token authentication")
        return Some(auth)
      } catch {
        case e: Exception =>
          val msg = s"Static token auth FAILED: ${e.getMessage}"
          if (config.authFailFast) throw new RuntimeException(msg, e)
          logError(msg)
          return None
        }
    }

    // 3. Databricks-native auth via the Java SDK for workspace OTLP endpoints.
    if (DatabricksDetector.isWorkspaceOtlpEndpoint(effectiveEndpoint)) {
      try {
        val auth = new DatabricksNativeAuthProvider(effectiveEndpoint)
        auth.validate()
        logInfo("Using Databricks native authentication")
        return Some(auth)
      } catch {
        case e: Exception =>
          val msg =
            s"Databricks native auth FAILED — telemetry will not be exported. " +
              s"Check workspace-native auth or provide explicit OAuth credentials. Error: ${e.getMessage}"
          if (config.authFailFast) throw new RuntimeException(msg, e)
          logError(msg)
          return None
      }
    }

    None
  }

  private def fromSdk(
      tracerProvider: SdkTracerProvider,
      meterProvider: SdkMeterProvider,
      loggerProvider: SdkLoggerProvider,
      dbgMetrics: Option[DebugMetricsRegistry],
      flushTimeoutMs: Long
  ): OtelSetup = {
    val sdk = OpenTelemetrySdk
      .builder()
      .setTracerProvider(tracerProvider)
      .setMeterProvider(meterProvider)
      .setLoggerProvider(loggerProvider)
      .build()

    new OtelSetup {
      private val closed = new AtomicBoolean(false)
      val tracer: Tracer = sdk.getTracer(InstrumentationName, InstrumentationVersion)
      val meter: Meter = sdk.getMeter(InstrumentationName)
      val logger: Logger = loggerProvider.get(InstrumentationName)
      val debugMetrics: Option[DebugMetricsRegistry] = dbgMetrics

      private def awaitFlush(signal: String, result: CompletableResultCode): Unit = {
        result.join(flushTimeoutMs, TimeUnit.MILLISECONDS)
        if (!(result.isDone && result.isSuccess)) {
          logWarning(s"Timed out waiting ${flushTimeoutMs}ms for $signal force flush; telemetry may be stale.")
        }
      }

      def forceFlushLogs(): Unit = {
        if (closed.get()) return
        awaitFlush("logs", loggerProvider.forceFlush())
        OtelLogFlushRegistry.forceFlush()
      }
      def forceFlush(): Unit = {
        if (closed.get()) return
        awaitFlush("traces", tracerProvider.forceFlush())
        awaitFlush("metrics", meterProvider.forceFlush())
        forceFlushLogs()
      }
      def shutdown(): Unit = {
        if (closed.compareAndSet(false, true)) {
          try sdk.close()
          finally unregisterFromShutdown(this)
        }
      }
    }
  }

  private def registerForShutdown(setup: OtelSetup): Unit = {
    shutdownSetups.add(setup)
    if (shutdownHookRegistered.compareAndSet(false, true)) {
      // Ensure telemetry is flushed on JVM shutdown. On Databricks,
      // onApplicationEnd is never called because SparkContext stays alive.
      Runtime.getRuntime.addShutdownHook(new Thread("otel-shutdown") {
        override def run(): Unit = {
          val drainers = shutdownDrainers.iterator()
          while (drainers.hasNext) {
            val drainer = drainers.next()
            try drainer.run()
            catch {
              case e: Exception =>
                System.err.println(s"OTel listener drain error: ${e.getMessage}")
            }
          }
          val it = shutdownSetups.iterator()
          while (it.hasNext) {
            val s = it.next()
            try {
              s.forceFlush()
              s.shutdown()
            } catch {
              case e: Exception =>
                System.err.println(s"OTel shutdown error: ${e.getMessage}")
            }
          }
        }
      })
    }
  }

  private def unregisterFromShutdown(setup: OtelSetup): Unit =
    shutdownSetups.remove(setup)

  private[spark] def registerShutdownDrainer(drainer: Runnable): Runnable = {
    shutdownDrainers.add(drainer)
    drainer
  }

  private[spark] def unregisterShutdownDrainer(drainer: Runnable): Unit =
    if (drainer != null) shutdownDrainers.remove(drainer)
}
