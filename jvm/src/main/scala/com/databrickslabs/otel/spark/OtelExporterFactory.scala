package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.auth.AuthHeaderProvider
import com.databrickslabs.otel.spark.databricks.DatabricksDetector
import io.opentelemetry.exporter.otlp.http.logs.OtlpHttpLogRecordExporter
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporter
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter
import io.opentelemetry.exporter.otlp.logs.OtlpGrpcLogRecordExporter
import io.opentelemetry.exporter.otlp.metrics.OtlpGrpcMetricExporter
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter
import io.opentelemetry.exporter.otlp.zerobus.logs.OtlpZerobusLogRecordExporter
import io.opentelemetry.exporter.otlp.zerobus.metrics.OtlpZerobusMetricExporter
import io.opentelemetry.exporter.otlp.zerobus.trace.OtlpZerobusSpanExporter
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.logs.`export`.LogRecordExporter
import io.opentelemetry.sdk.metrics.`export`.MetricExporter
import io.opentelemetry.sdk.trace.`export`.SpanExporter

import java.time.Duration
import java.util
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.jdk.CollectionConverters._

object ExporterConfigKeys {
  val Connector = "spark.otel.exporter.connector"
  val ZerobusServerEndpoint = "spark.otel.exporter.zerobus.server.endpoint"
  val ZerobusWorkspaceEndpoint = "spark.otel.exporter.zerobus.workspace.endpoint"
  val ZerobusMaxInflight = "spark.otel.exporter.zerobus.max.inflight"
  val ZerobusRecovery = "spark.otel.exporter.zerobus.recovery"

  val ExtraConfConnector = "exporterConnector"
  val ExtraConfZerobusServerEndpoint = "zerobusServerEndpoint"
  val ExtraConfZerobusWorkspaceEndpoint = "zerobusWorkspaceEndpoint"
  val ExtraConfZerobusMaxInflight = "zerobusMaxInflight"
  val ExtraConfZerobusRecovery = "zerobusRecovery"
  val ExtraConfFanoutEndpoint = "fanoutEndpoint"
  val ExtraConfFanoutProtocol = "fanoutProtocol"
  val ExtraConfFanoutHeaders = "fanoutHeaders"
}

sealed trait ExporterConnector {
  def configValue: String
  override def toString: String = configValue
}

object ExporterConnector {
  case object Unary extends ExporterConnector {
    override val configValue: String = "unary"
  }

  case object StreamingGrpc extends ExporterConnector {
    override val configValue: String = "streaming_grpc"
  }

  def parse(raw: String): ExporterConnector =
    Option(raw).map(_.trim.toLowerCase).getOrElse(Unary.configValue) match {
      case Unary.configValue => Unary
      case StreamingGrpc.configValue => StreamingGrpc
      case other =>
        throw new IllegalArgumentException(
          s"Unknown exporter connector: $other. Must be one of: ${Unary.configValue}, ${StreamingGrpc.configValue}"
        )
    }
}

object OtelExporterFactory {

  def buildSpanExporter(
      config: ListenerConfig,
      effectiveEndpoint: String,
      auth: Option[AuthHeaderProvider]
  ): SpanExporter =
    buildSpanExporter(
      fromConfig(config, effectiveEndpoint, auth),
      config.databricksTracesTable,
      signalName = "traces",
      tableKey = "spark.otel.databricks.traces.table"
    )

  def buildMetricExporter(
      config: ListenerConfig,
      effectiveEndpoint: String,
      auth: Option[AuthHeaderProvider]
  ): MetricExporter =
    buildMetricExporter(
      fromConfig(config, effectiveEndpoint, auth),
      config.databricksMetricsTable,
      signalName = "metrics",
      tableKey = "spark.otel.databricks.metrics.table"
    )

  def buildLogExporter(
      config: ListenerConfig,
      effectiveEndpoint: String,
      auth: Option[AuthHeaderProvider]
  ): LogRecordExporter =
    buildLogExporter(
      fromConfig(config, effectiveEndpoint, auth),
      config.databricksLogsTable,
      signalName = "logs",
      tableKey = "spark.otel.databricks.logs.table"
    )

  def buildSpanExporter(
      extraConf: util.Map[String, String],
      endpoint: String,
      auth: Option[AuthHeaderProvider]
  ): SpanExporter =
    buildSpanExporter(
      fromExtraConf(extraConf, endpoint, auth),
      Option(extraConf.get("databricksTracesTable")),
      signalName = "traces",
      tableKey = "spark.otel.databricks.traces.table"
    )

  def buildMetricExporter(
      extraConf: util.Map[String, String],
      endpoint: String,
      auth: Option[AuthHeaderProvider]
  ): MetricExporter =
    buildMetricExporter(
      fromExtraConf(extraConf, endpoint, auth),
      Option(extraConf.get("databricksMetricsTable")),
      signalName = "metrics",
      tableKey = "spark.otel.databricks.metrics.table"
    )

  def buildLogExporter(
      extraConf: util.Map[String, String],
      endpoint: String,
      auth: Option[AuthHeaderProvider]
  ): LogRecordExporter =
    buildLogExporter(
      fromExtraConf(extraConf, endpoint, auth),
      Option(extraConf.get("databricksLogsTable")),
      signalName = "logs",
      tableKey = "spark.otel.databricks.logs.table"
    )

  def connectorFromExtraConf(extraConf: util.Map[String, String]): ExporterConnector =
    ExporterConnector.parse(Option(extraConf.get(ExporterConfigKeys.ExtraConfConnector)).getOrElse(ExporterConnector.Unary.configValue))

  private case class TransportSettings(
      connector: ExporterConnector,
      endpoint: String,
      protocol: String,
      headers: Map[String, String],
      authHeaderProvider: Option[AuthHeaderProvider],
      timeout: Duration,
      zerobusServerEndpoint: Option[String],
      zerobusWorkspaceEndpoint: Option[String],
      zerobusClientId: Option[String],
      zerobusClientSecret: Option[String],
      fanoutEndpoint: Option[String],
      fanoutProtocol: String,
      fanoutHeaders: Map[String, String],
      zerobusMaxInflight: Int,
      zerobusRecovery: Boolean
  )

  private case class ResolvedStreamingConfig(
      serverEndpoint: String,
      workspaceEndpoint: String,
      tableName: String,
      clientId: String,
      clientSecret: String,
      maxInflight: Int,
      recovery: Boolean
  )

  private def fromConfig(
      config: ListenerConfig,
      effectiveEndpoint: String,
      auth: Option[AuthHeaderProvider]
  ): TransportSettings =
    TransportSettings(
      connector = config.exporterConnector,
      endpoint = effectiveEndpoint,
      protocol = config.protocol,
      headers = config.headers,
      authHeaderProvider = auth,
      timeout = Duration.ofMillis(config.exporterTimeoutMs),
      zerobusServerEndpoint = config.zerobusServerEndpoint,
      zerobusWorkspaceEndpoint = config.zerobusWorkspaceEndpoint.orElse(deriveWorkspaceEndpoint(effectiveEndpoint)),
      zerobusClientId = config.authClientId,
      zerobusClientSecret = config.authClientSecret,
      fanoutEndpoint = config.fanoutEndpoint,
      fanoutProtocol = config.fanoutProtocol,
      fanoutHeaders = config.fanoutHeaders,
      zerobusMaxInflight = config.zerobusMaxInflight,
      zerobusRecovery = config.zerobusRecovery
    )

  private def fromExtraConf(
      extraConf: util.Map[String, String],
      endpoint: String,
      auth: Option[AuthHeaderProvider]
  ): TransportSettings = {
    val resolvedEndpoint = Option(endpoint).getOrElse("")
    TransportSettings(
      connector = connectorFromExtraConf(extraConf),
      endpoint = resolvedEndpoint,
      protocol = Option(extraConf.get("protocol")).getOrElse("http/protobuf"),
      headers = HeaderCodec.parse(Option(extraConf.get("headers")).getOrElse("")),
      authHeaderProvider = auth,
      timeout = Duration.ofMillis(Option(extraConf.get("exporterTimeoutMs")).filter(_.nonEmpty).flatMap(s => scala.util.Try(s.toLong).toOption).getOrElse(10000L)),
      zerobusServerEndpoint = Option(extraConf.get(ExporterConfigKeys.ExtraConfZerobusServerEndpoint)),
      zerobusWorkspaceEndpoint = Option(extraConf.get(ExporterConfigKeys.ExtraConfZerobusWorkspaceEndpoint)).orElse(deriveWorkspaceEndpoint(resolvedEndpoint)),
      zerobusClientId = Option(extraConf.get("authClientId")),
      zerobusClientSecret = Option(extraConf.get("authClientSecret")),
      fanoutEndpoint = Option(extraConf.get(ExporterConfigKeys.ExtraConfFanoutEndpoint)).filter(_.nonEmpty),
      fanoutProtocol = Option(extraConf.get(ExporterConfigKeys.ExtraConfFanoutProtocol)).filter(_.nonEmpty).getOrElse("http/protobuf"),
      fanoutHeaders = HeaderCodec.parse(Option(extraConf.get(ExporterConfigKeys.ExtraConfFanoutHeaders)).getOrElse("")),
      zerobusMaxInflight = Option(extraConf.get(ExporterConfigKeys.ExtraConfZerobusMaxInflight)).filter(_.nonEmpty).flatMap(s => scala.util.Try(s.toInt).toOption).getOrElse(1024),
      zerobusRecovery = Option(extraConf.get(ExporterConfigKeys.ExtraConfZerobusRecovery)).filter(_.nonEmpty).flatMap(s => scala.util.Try(s.toBoolean).toOption).getOrElse(true)
    )
  }

  private def buildSpanExporter(
      settings: TransportSettings,
      table: Option[String],
      signalName: String,
      tableKey: String
  ): SpanExporter =
    DynamicDatabricksResourceExporters.wrap(withOptionalFanoutSpan(settings) {
      settings.connector match {
      case ExporterConnector.Unary => buildUnarySpanExporter(settings, table)
      case ExporterConnector.StreamingGrpc => buildStreamingSpanExporter(settings, table, signalName, tableKey)
      }
    })

  private def buildMetricExporter(
      settings: TransportSettings,
      table: Option[String],
      signalName: String,
      tableKey: String
  ): MetricExporter =
    DynamicDatabricksResourceExporters.wrap(withOptionalFanoutMetric(settings) {
      settings.connector match {
      case ExporterConnector.Unary => buildUnaryMetricExporter(settings, table)
      case ExporterConnector.StreamingGrpc => buildStreamingMetricExporter(settings, table, signalName, tableKey)
      }
    })

  private def buildLogExporter(
      settings: TransportSettings,
      table: Option[String],
      signalName: String,
      tableKey: String
  ): LogRecordExporter =
    DynamicDatabricksResourceExporters.wrap(withOptionalFanoutLog(settings) {
      settings.connector match {
      case ExporterConnector.Unary => buildUnaryLogExporter(settings, table)
      case ExporterConnector.StreamingGrpc => buildStreamingLogExporter(settings, table, signalName, tableKey)
      }
    })

  private def withOptionalFanoutSpan(settings: TransportSettings)(primaryBuilder: => SpanExporter): SpanExporter = {
    val primary = primaryBuilder
    settings.fanoutEndpoint.filter(_.trim.nonEmpty) match {
      case Some(fanoutEndpoint) if !sameTarget(settings.endpoint, fanoutEndpoint, settings.protocol, settings.fanoutProtocol) =>
        new FanoutSpanExporter(primary, createUnarySpanExporter(settings.copy(
          connector = ExporterConnector.Unary,
          endpoint = fanoutEndpoint,
          protocol = settings.fanoutProtocol,
          headers = settings.fanoutHeaders,
          authHeaderProvider = None,
          zerobusServerEndpoint = None,
          zerobusWorkspaceEndpoint = None,
          zerobusClientId = None,
          zerobusClientSecret = None
        ), settings.fanoutHeaders))
      case _ => primary
    }
  }

  private def withOptionalFanoutMetric(settings: TransportSettings)(primaryBuilder: => MetricExporter): MetricExporter = {
    val primary = primaryBuilder
    settings.fanoutEndpoint.filter(_.trim.nonEmpty) match {
      case Some(fanoutEndpoint) if !sameTarget(settings.endpoint, fanoutEndpoint, settings.protocol, settings.fanoutProtocol) =>
        new FanoutMetricExporter(primary, createUnaryMetricExporter(settings.copy(
          connector = ExporterConnector.Unary,
          endpoint = fanoutEndpoint,
          protocol = settings.fanoutProtocol,
          headers = settings.fanoutHeaders,
          authHeaderProvider = None,
          zerobusServerEndpoint = None,
          zerobusWorkspaceEndpoint = None,
          zerobusClientId = None,
          zerobusClientSecret = None
        ), settings.fanoutHeaders))
      case _ => primary
    }
  }

  private def withOptionalFanoutLog(settings: TransportSettings)(primaryBuilder: => LogRecordExporter): LogRecordExporter = {
    val primary = primaryBuilder
    settings.fanoutEndpoint.filter(_.trim.nonEmpty) match {
      case Some(fanoutEndpoint) if !sameTarget(settings.endpoint, fanoutEndpoint, settings.protocol, settings.fanoutProtocol) =>
        new FanoutLogExporter(primary, createUnaryLogExporter(settings.copy(
          connector = ExporterConnector.Unary,
          endpoint = fanoutEndpoint,
          protocol = settings.fanoutProtocol,
          headers = settings.fanoutHeaders,
          authHeaderProvider = None,
          zerobusServerEndpoint = None,
          zerobusWorkspaceEndpoint = None,
          zerobusClientId = None,
          zerobusClientSecret = None
        ), settings.fanoutHeaders))
      case _ => primary
    }
  }

  private def buildUnarySpanExporter(settings: TransportSettings, table: Option[String]): SpanExporter = {
    val staticHeaders = unaryStaticHeaders(settings.headers, table)
    settings.authHeaderProvider match {
      case Some(authHeaderProvider) =>
        new RefreshingSpanExporter(staticHeaders, authHeaderProvider, headers =>
          createUnarySpanExporter(settings, headers)
        )
      case None =>
        createUnarySpanExporter(settings, staticHeaders)
    }
  }

  private def buildUnaryMetricExporter(settings: TransportSettings, table: Option[String]): MetricExporter = {
    val staticHeaders = unaryStaticHeaders(settings.headers, table)
    settings.authHeaderProvider match {
      case Some(authHeaderProvider) =>
        new RefreshingMetricExporter(staticHeaders, authHeaderProvider, headers =>
          createUnaryMetricExporter(settings, headers)
        )
      case None =>
        createUnaryMetricExporter(settings, staticHeaders)
    }
  }

  private def buildUnaryLogExporter(settings: TransportSettings, table: Option[String]): LogRecordExporter = {
    val staticHeaders = unaryStaticHeaders(settings.headers, table)
    settings.authHeaderProvider match {
      case Some(authHeaderProvider) =>
        new RefreshingLogExporter(staticHeaders, authHeaderProvider, headers =>
          createUnaryLogExporter(settings, headers)
        )
      case None =>
        createUnaryLogExporter(settings, staticHeaders)
    }
  }

  private def buildStreamingSpanExporter(
      settings: TransportSettings,
      table: Option[String],
      signalName: String,
      tableKey: String
  ): SpanExporter = {
    val resolved = requireStreamingConfig(settings, table, signalName, tableKey)
    OtlpZerobusSpanExporter.builder()
      .setServerEndpoint(resolved.serverEndpoint)
      .setWorkspaceEndpoint(resolved.workspaceEndpoint)
      .setTableName(resolved.tableName)
      .setClientId(resolved.clientId)
      .setClientSecret(resolved.clientSecret)
      .setTimeout(settings.timeout)
      .setMaxInflightExports(resolved.maxInflight)
      .setRecovery(resolved.recovery)
      .build()
  }

  private def buildStreamingMetricExporter(
      settings: TransportSettings,
      table: Option[String],
      signalName: String,
      tableKey: String
  ): MetricExporter = {
    val resolved = requireStreamingConfig(settings, table, signalName, tableKey)
    OtlpZerobusMetricExporter.builder()
      .setServerEndpoint(resolved.serverEndpoint)
      .setWorkspaceEndpoint(resolved.workspaceEndpoint)
      .setTableName(resolved.tableName)
      .setClientId(resolved.clientId)
      .setClientSecret(resolved.clientSecret)
      .setTimeout(settings.timeout)
      .setMaxInflightExports(resolved.maxInflight)
      .setRecovery(resolved.recovery)
      .build()
  }

  private def buildStreamingLogExporter(
      settings: TransportSettings,
      table: Option[String],
      signalName: String,
      tableKey: String
  ): LogRecordExporter = {
    val resolved = requireStreamingConfig(settings, table, signalName, tableKey)
    OtlpZerobusLogRecordExporter.builder()
      .setServerEndpoint(resolved.serverEndpoint)
      .setWorkspaceEndpoint(resolved.workspaceEndpoint)
      .setTableName(resolved.tableName)
      .setClientId(resolved.clientId)
      .setClientSecret(resolved.clientSecret)
      .setTimeout(settings.timeout)
      .setMaxInflightExports(resolved.maxInflight)
      .setRecovery(resolved.recovery)
      .build()
  }

  private def createUnarySpanExporter(
      settings: TransportSettings,
      headers: Map[String, String]
  ): SpanExporter = {
    if (settings.protocol == "grpc") {
      val builder = OtlpGrpcSpanExporter.builder()
        .setEndpoint(settings.endpoint.stripSuffix("/"))
        .setTimeout(settings.timeout)
      addUnaryHeaders(builder, headers)((b, k, v) => b.addHeader(k, v))
      builder.build()
    } else {
      val builder = OtlpHttpSpanExporter.builder()
        .setEndpoint(settings.endpoint.stripSuffix("/") + "/v1/traces")
        .setTimeout(settings.timeout)
      addUnaryHeaders(builder, headers)((b, k, v) => b.addHeader(k, v))
      builder.build()
    }
  }

  private def createUnaryMetricExporter(
      settings: TransportSettings,
      headers: Map[String, String]
  ): MetricExporter = {
    if (settings.protocol == "grpc") {
      val builder = OtlpGrpcMetricExporter.builder()
        .setEndpoint(settings.endpoint.stripSuffix("/"))
        .setTimeout(settings.timeout)
      addUnaryHeaders(builder, headers)((b, k, v) => b.addHeader(k, v))
      builder.build()
    } else {
      val builder = OtlpHttpMetricExporter.builder()
        .setEndpoint(settings.endpoint.stripSuffix("/") + "/v1/metrics")
        .setTimeout(settings.timeout)
      addUnaryHeaders(builder, headers)((b, k, v) => b.addHeader(k, v))
      builder.build()
    }
  }

  private def createUnaryLogExporter(
      settings: TransportSettings,
      headers: Map[String, String]
  ): LogRecordExporter = {
    if (settings.protocol == "grpc") {
      val builder = OtlpGrpcLogRecordExporter.builder()
        .setEndpoint(settings.endpoint.stripSuffix("/"))
        .setTimeout(settings.timeout)
      addUnaryHeaders(builder, headers)((b, k, v) => b.addHeader(k, v))
      builder.build()
    } else {
      val builder = OtlpHttpLogRecordExporter.builder()
        .setEndpoint(settings.endpoint.stripSuffix("/") + "/v1/logs")
        .setTimeout(settings.timeout)
      addUnaryHeaders(builder, headers)((b, k, v) => b.addHeader(k, v))
      builder.build()
    }
  }

  private def addUnaryHeaders[B](
      builder: B,
      headers: Map[String, String]
  )(
      addHeader: (B, String, String) => Unit
  ): B = {
    headers.foreach { case (k, v) => addHeader(builder, k, v) }
    builder
  }

  private def unaryStaticHeaders(
      headers: Map[String, String],
      table: Option[String]
  ): Map[String, String] =
    headers ++ DatabricksDetector.ucTableHeader(table)

  private[spark] def resolveUnaryHeaders(
      staticHeaders: Map[String, String],
      authHeaderProvider: AuthHeaderProvider
  ): Map[String, String] = {
    val merged = scala.collection.mutable.LinkedHashMap.empty[String, String]
    staticHeaders.foreach { case (k, v) => merged.put(k, v) }
    val authHeaders = authHeaderProvider.headers()
    if (authHeaders != null) {
      authHeaders.asScala.foreach { case (k, v) =>
        if (k != null && v != null) merged.put(k, v)
      }
    }
    merged.toMap
  }

  private def sameTarget(primaryEndpoint: String, fanoutEndpoint: String, primaryProtocol: String, fanoutProtocol: String): Boolean =
    Option(primaryEndpoint).map(_.trim.stripSuffix("/")).getOrElse("") == Option(fanoutEndpoint).map(_.trim.stripSuffix("/")).getOrElse("") &&
      Option(primaryProtocol).map(_.trim.toLowerCase).getOrElse("http/protobuf") ==
      Option(fanoutProtocol).map(_.trim.toLowerCase).getOrElse("http/protobuf")

  private def combineResults(results: CompletableResultCode*): CompletableResultCode = {
    val codes = results.filter(_ != null)
    if (codes.isEmpty) return CompletableResultCode.ofSuccess()
    if (codes.lengthCompare(1) == 0) return codes.head
    val combined = new CompletableResultCode()
    val remaining = new AtomicInteger(codes.size)
    val failed = new AtomicBoolean(false)
    codes.foreach { result =>
      result.whenComplete { () =>
        if (!result.isSuccess) failed.set(true)
        if (remaining.decrementAndGet() == 0) {
          if (failed.get()) combined.fail()
          else combined.succeed()
        }
      }
    }
    combined
  }

  private final class FanoutSpanExporter(primary: SpanExporter, secondary: SpanExporter) extends SpanExporter {
    override def `export`(spans: util.Collection[io.opentelemetry.sdk.trace.data.SpanData]): CompletableResultCode =
      combineResults(primary.`export`(spans), secondary.`export`(spans))

    override def flush(): CompletableResultCode = combineResults(primary.flush(), secondary.flush())
    override def shutdown(): CompletableResultCode = combineResults(primary.shutdown(), secondary.shutdown())
  }

  private final class FanoutMetricExporter(primary: MetricExporter, secondary: MetricExporter) extends MetricExporter {
    override def `export`(metrics: util.Collection[io.opentelemetry.sdk.metrics.data.MetricData]): CompletableResultCode =
      combineResults(primary.`export`(metrics), secondary.`export`(metrics))

    override def getAggregationTemporality(
        instrumentType: io.opentelemetry.sdk.metrics.InstrumentType
    ): io.opentelemetry.sdk.metrics.data.AggregationTemporality =
      primary.getAggregationTemporality(instrumentType)

    override def getDefaultAggregation(
        instrumentType: io.opentelemetry.sdk.metrics.InstrumentType
    ): io.opentelemetry.sdk.metrics.Aggregation =
      primary.getDefaultAggregation(instrumentType)

    override def flush(): CompletableResultCode = combineResults(primary.flush(), secondary.flush())
    override def shutdown(): CompletableResultCode = combineResults(primary.shutdown(), secondary.shutdown())
  }

  private final class FanoutLogExporter(primary: LogRecordExporter, secondary: LogRecordExporter) extends LogRecordExporter {
    override def `export`(logs: util.Collection[io.opentelemetry.sdk.logs.data.LogRecordData]): CompletableResultCode =
      combineResults(primary.`export`(logs), secondary.`export`(logs))

    override def flush(): CompletableResultCode = combineResults(primary.flush(), secondary.flush())
    override def shutdown(): CompletableResultCode = combineResults(primary.shutdown(), secondary.shutdown())
  }

  private final class RefreshingSpanExporter(
      staticHeaders: Map[String, String],
      authHeaderProvider: AuthHeaderProvider,
      createDelegate: Map[String, String] => SpanExporter
  ) extends SpanExporter {
    private val lock = new Object
    @volatile private var currentHeaders = resolveUnaryHeaders(staticHeaders, authHeaderProvider)
    @volatile private var delegate = createDelegate(currentHeaders)

    override def `export`(spans: util.Collection[io.opentelemetry.sdk.trace.data.SpanData]) =
      currentDelegate().`export`(spans)

    override def flush() = currentDelegate().flush()

    override def shutdown() =
      lock.synchronized {
        delegate.shutdown()
      }

    private def currentDelegate(): SpanExporter = {
      refreshIfNeeded()
      delegate
    }

    private def refreshIfNeeded(): Unit = {
      val nextHeaders =
        try resolveUnaryHeaders(staticHeaders, authHeaderProvider)
        catch { case _: Exception => return }
      if (nextHeaders != currentHeaders) {
        lock.synchronized {
          if (nextHeaders != currentHeaders) {
            val previous = delegate
            val rebuilt = createDelegate(nextHeaders)
            delegate = rebuilt
            currentHeaders = nextHeaders
            previous.shutdown()
          }
        }
      }
    }
  }

  private final class RefreshingMetricExporter(
      staticHeaders: Map[String, String],
      authHeaderProvider: AuthHeaderProvider,
      createDelegate: Map[String, String] => MetricExporter
  ) extends MetricExporter {
    private val lock = new Object
    @volatile private var currentHeaders = resolveUnaryHeaders(staticHeaders, authHeaderProvider)
    @volatile private var delegate = createDelegate(currentHeaders)

    override def `export`(metrics: util.Collection[io.opentelemetry.sdk.metrics.data.MetricData]) =
      currentDelegate().`export`(metrics)

    override def getAggregationTemporality(
        instrumentType: io.opentelemetry.sdk.metrics.InstrumentType
    ): io.opentelemetry.sdk.metrics.data.AggregationTemporality =
      currentDelegate().getAggregationTemporality(instrumentType)

    override def getDefaultAggregation(
        instrumentType: io.opentelemetry.sdk.metrics.InstrumentType
    ): io.opentelemetry.sdk.metrics.Aggregation =
      currentDelegate().getDefaultAggregation(instrumentType)

    override def flush() = currentDelegate().flush()

    override def shutdown() =
      lock.synchronized {
        delegate.shutdown()
      }

    private def currentDelegate(): MetricExporter = {
      refreshIfNeeded()
      delegate
    }

    private def refreshIfNeeded(): Unit = {
      val nextHeaders =
        try resolveUnaryHeaders(staticHeaders, authHeaderProvider)
        catch { case _: Exception => return }
      if (nextHeaders != currentHeaders) {
        lock.synchronized {
          if (nextHeaders != currentHeaders) {
            val previous = delegate
            val rebuilt = createDelegate(nextHeaders)
            delegate = rebuilt
            currentHeaders = nextHeaders
            previous.shutdown()
          }
        }
      }
    }
  }

  private final class RefreshingLogExporter(
      staticHeaders: Map[String, String],
      authHeaderProvider: AuthHeaderProvider,
      createDelegate: Map[String, String] => LogRecordExporter
  ) extends LogRecordExporter {
    private val lock = new Object
    @volatile private var currentHeaders = resolveUnaryHeaders(staticHeaders, authHeaderProvider)
    @volatile private var delegate = createDelegate(currentHeaders)

    override def `export`(logs: util.Collection[io.opentelemetry.sdk.logs.data.LogRecordData]) =
      currentDelegate().`export`(logs)

    override def flush() = currentDelegate().flush()

    override def shutdown() =
      lock.synchronized {
        delegate.shutdown()
      }

    private def currentDelegate(): LogRecordExporter = {
      refreshIfNeeded()
      delegate
    }

    private def refreshIfNeeded(): Unit = {
      val nextHeaders =
        try resolveUnaryHeaders(staticHeaders, authHeaderProvider)
        catch { case _: Exception => return }
      if (nextHeaders != currentHeaders) {
        lock.synchronized {
          if (nextHeaders != currentHeaders) {
            val previous = delegate
            val rebuilt = createDelegate(nextHeaders)
            delegate = rebuilt
            currentHeaders = nextHeaders
            previous.shutdown()
          }
        }
      }
    }
  }

  private def requireStreamingConfig(
      settings: TransportSettings,
      table: Option[String],
      signalName: String,
      tableKey: String
  ): ResolvedStreamingConfig = {
    val tableName = table.filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(
        s"$signalName exporter requires $tableKey when ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }
    val serverEndpoint = settings.zerobusServerEndpoint.filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(
        s"${ExporterConfigKeys.ZerobusServerEndpoint} is required when ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }
    val workspaceEndpoint = settings.zerobusWorkspaceEndpoint.filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(
        s"${ExporterConfigKeys.ZerobusWorkspaceEndpoint} is required, or spark.otel.exporter.otlp.endpoint must end with /api/2.0/otel, when ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }
    val clientId = settings.zerobusClientId.filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(
        s"spark.otel.auth.client.id is required when ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }
    val clientSecret = settings.zerobusClientSecret.filter(_.nonEmpty).getOrElse {
      throw new IllegalArgumentException(
        s"spark.otel.auth.client.secret is required when ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }

    ResolvedStreamingConfig(
      serverEndpoint = serverEndpoint,
      workspaceEndpoint = workspaceEndpoint,
      tableName = tableName,
      clientId = clientId,
      clientSecret = clientSecret,
      maxInflight = settings.zerobusMaxInflight,
      recovery = settings.zerobusRecovery
    )
  }

  private[spark] def deriveWorkspaceEndpoint(endpoint: String): Option[String] = {
    val clean = Option(endpoint).map(_.trim.stripSuffix("/")).getOrElse("")
    val suffix = "/api/2.0/otel"
    if (clean.endsWith(suffix)) Some(clean.dropRight(suffix.length)) else None
  }
}
