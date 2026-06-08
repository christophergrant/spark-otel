package com.databrickslabs.otel.spark

import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging

sealed trait TaskMode
object TaskMode {
  case object Logs   extends TaskMode
  case object Hybrid extends TaskMode
  case object Full   extends TaskMode

  def parse(s: String): TaskMode = s.toLowerCase match {
    case "logs"   => Logs
    case "hybrid" => Hybrid
    case "full"   => Full
    case other    => throw new IllegalArgumentException(s"Unknown task mode: $other. Must be one of: logs, hybrid, full")
  }
}

case class ListenerConfig(
    endpoint: String,
    protocol: String,
    exporterConnector: ExporterConnector,
    zerobusServerEndpoint: Option[String],
    zerobusWorkspaceEndpoint: Option[String],
    zerobusMaxInflight: Int,
    zerobusRecovery: Boolean,
    serviceName: String,
    taskMode: TaskMode,
    taskSamplingRate: Double,
    taskFirstN: Int,
    maxTaskSpansPerStage: Int,
    taskSchedulingDiagnosticsEnabled: Boolean,
    tracesEnabled: Boolean,
    metricsEnabled: Boolean,
    logsEnabled: Boolean,
    headers: Map[String, String],
    fanoutEndpoint: Option[String],
    fanoutProtocol: String,
    fanoutHeaders: Map[String, String],
    // OAuth service principal authentication
    authClientId: Option[String],
    authClientSecret: Option[String],
    authTokenUrl: Option[String],
    authScopes: String,
    // Static bearer token authentication (OSS Spark)
    authToken: Option[String],
    // If true, fail startup when authentication cannot be resolved.
    authFailFast: Boolean,
    // Databricks UC table routing headers (per-signal)
    databricksTracesTable: Option[String],
    databricksLogsTable: Option[String],
    databricksMetricsTable: Option[String],
    // Connection validation
    connectionValidate: Boolean,
    // Structured Streaming
    streamingEnabled: Boolean,
    // Custom resource attributes from spark.otel.resource.attributes.*
    customAttributes: Map[String, String],
    // Host metrics collection via SparkPlugin
    hostEnabled: Boolean,
    hostIntervalSeconds: Int,
    hostDiskDevices: Option[Seq[String]],
    hostDiskDetailedMetricsEnabled: Boolean,
    hostShuffleServiceEnabled: Boolean,
    hostShuffleServiceDetailedMetricsEnabled: Boolean,
    hostNetInterfaces: Option[Seq[String]],
    hostExecutorExtendedMetricsEnabled: Boolean,
    // Periodic JVM diagnostics (thread dumps + heap histograms)
    diagEnabled: Boolean,
    diagIntervalSeconds: Int,
    diagThreadDumpEnabled: Boolean,
    diagThreadDumpMaxChars: Int,
    diagThreadDumpIncludeInternal: Boolean,
    diagHeapHistoEnabled: Boolean,
    diagHeapHistoTopN: Int,
    diagHeapHistoLive: Boolean,
    // Executor-side task spans via SparkPlugin
    executorSpansEnabled: Boolean,
    // Executor telemetry transport: "direct" (each executor exports) or "driver_rpc" (route through driver)
    executorTransport: String,
    // If true, allow propagating explicit auth secrets to executors via Spark plugin extraConf.
    executorSecretPropagationEnabled: Boolean,
    // Executor log forwarding toggle for OtelLogPlugin (default depends on executorTransport)
    logForwardingEnabled: Boolean,
    // Log4j appender level (applies to driver + executor log forwarding)
    logLevel: String,
    // Batch processor tuning
    bspScheduleDelayMs: Long,
    bspExportTimeoutMs: Long,
    bspMaxQueueSize: Int,
    exporterTimeoutMs: Long,
    metricReaderIntervalMs: Long,
    // Bounded listener event queue capacity (Issue 3)
    listenerQueueCapacity: Int,
    // Executor span queue size for DriverSpanReceiver (Issue 4)
    executorSpanQueueSize: Int,
    // Task log sampling rate: 0.0-1.0, failed tasks always emitted (Issue 7)
    taskLogSamplingRate: Double,
    // Debug metrics for telemetry overhead measurement (otel.debug.* instruments)
    debugMetricsEnabled: Boolean,
    // When true, executor task spans omit zero-value metric attributes to reduce RPC wire size.
    // The driver defaults missing metrics to 0 on reconstruction, so exported telemetry is unchanged.
    executorRpcOmitZeros: Boolean
) {

  /**
   * Driver-side task completion logs are bursty and need lower-latency export than
   * the generic trace batch defaults, otherwise short-lived Databricks jobs can
   * finish before those log batches drain.
   */
  def taskLogsRequireLowLatency: Boolean =
    logsEnabled && taskLogSamplingRate > 0.0

  def effectiveLogBspScheduleDelayMs: Long =
    if (taskLogsRequireLowLatency)
      math.min(bspScheduleDelayMs, ListenerConfig.TaskLogMaxBspScheduleDelayMs)
    else
      bspScheduleDelayMs

  def effectiveLogBspMaxQueueSize: Int =
    if (taskLogsRequireLowLatency)
      math.max(bspMaxQueueSize, ListenerConfig.TaskLogMinBspQueueSize)
    else
      bspMaxQueueSize
}

object ListenerConfig extends Logging {

  private val ExecutorTransportKey = "spark.otel.executor.transport"
  private val LogForwardingEnabledKey = "spark.otel.log.forwarding.enabled"
  private val SparkAuthClientIdKey = "spark.otel.auth.client.id"
  private val SparkAuthClientSecretKey = "spark.otel.auth.client.secret"
  private val SparkAuthTokenUrlKey = "spark.otel.auth.token.url"
  private val AuthClientIdEnvKeys = Seq(
    "SPARK_OTEL_AUTH_CLIENT_ID",
    "OTEL_CLIENT_ID",
    "DATABRICKS_CLIENT_ID"
  )
  private val AuthClientSecretEnvKeys = Seq(
    "SPARK_OTEL_AUTH_CLIENT_SECRET",
    "OTEL_CLIENT_SECRET",
    "DATABRICKS_CLIENT_SECRET"
  )
  private val AuthTokenUrlEnvKeys = Seq(
    "SPARK_OTEL_AUTH_TOKEN_URL",
    "OTEL_TOKEN_URL"
  )
  private[spark] val TaskLogMaxBspScheduleDelayMs = 1000L
  private[spark] val TaskLogMinBspQueueSize = 16384

  private val DriverRpcTransport = "driver_rpc"
  private val DirectTransport = "direct"

  def fromSparkConf(conf: SparkConf): ListenerConfig =
    fromSparkConf(conf, sys.env)

  private[spark] def fromSparkConf(conf: SparkConf, env: collection.Map[String, String]): ListenerConfig = {
    val executorTransport = parseExecutorTransport(conf)
    val authClientId = resolveConfigOrEnv(conf, env, SparkAuthClientIdKey, AuthClientIdEnvKeys)
    val authClientSecret = resolveConfigOrEnv(conf, env, SparkAuthClientSecretKey, AuthClientSecretEnvKeys)
    val zerobusMaxInflight = requireIntAtLeast(
      ExporterConfigKeys.ZerobusMaxInflight,
      conf.getInt(ExporterConfigKeys.ZerobusMaxInflight, 1024),
      min = 1
    )
    warnIfPartialOAuth(authClientId, authClientSecret)
    val taskSamplingRate = requireUnitInterval(
      "spark.otel.task.sampling.rate",
      conf.getDouble("spark.otel.task.sampling.rate", 0.0)
    )
    val taskFirstN = requireIntAtLeast(
      "spark.otel.task.sampling.firstN",
      conf.getInt("spark.otel.task.sampling.firstN", 3),
      min = 0
    )
    val maxTaskSpansPerStage = requireIntAtLeast(
      "spark.otel.task.maxSpansPerStage",
      conf.getInt("spark.otel.task.maxSpansPerStage", 100),
      min = 0
    )
    val taskLogSamplingRate = requireUnitInterval(
      "spark.otel.task.logs.sampling.rate",
      conf.getDouble("spark.otel.task.logs.sampling.rate", 0.0)
    )
    val hostIntervalSeconds = requireIntAtLeast(
      "spark.otel.host.interval",
      conf.getInt("spark.otel.host.interval", 15),
      min = 1
    )
    val diagIntervalSeconds = requireIntAtLeast(
      "spark.otel.diag.interval",
      conf.getInt("spark.otel.diag.interval", 120),
      min = 1
    )
    val diagThreadDumpMaxChars = requireIntAtLeast(
      "spark.otel.diag.threadDump.maxChars",
      conf.getInt("spark.otel.diag.threadDump.maxChars", 262144),
      min = 1
    )
    val diagHeapHistoTopN = requireIntAtLeast(
      "spark.otel.diag.heapHisto.topN",
      conf.getInt("spark.otel.diag.heapHisto.topN", 50),
      min = 1
    )
    val bspScheduleDelayMs = requireLongAtLeast(
      "spark.otel.bsp.schedule.delay",
      conf.getLong("spark.otel.bsp.schedule.delay", 5000L),
      min = 0L
    )
    val bspExportTimeoutMs = requireLongAtLeast(
      "spark.otel.bsp.export.timeout",
      conf.getLong("spark.otel.bsp.export.timeout", 30000L),
      min = 1L
    )
    val bspMaxQueueSize = requireIntAtLeast(
      "spark.otel.bsp.max.queue.size",
      conf.getInt("spark.otel.bsp.max.queue.size", 2048),
      min = 1
    )
    val exporterTimeoutMs = requireLongAtLeast(
      "spark.otel.exporter.otlp.timeout",
      conf.getLong("spark.otel.exporter.otlp.timeout", 10000L),
      min = 1L
    )
    val metricReaderIntervalMs = requireLongAtLeast(
      "spark.otel.metric.reader.interval",
      conf.getLong("spark.otel.metric.reader.interval", 10000L),
      min = 1L
    )
    val listenerQueueCapacity = requireIntAtLeast(
      "spark.otel.listener.queue.capacity",
      conf.getInt("spark.otel.listener.queue.capacity", 10000),
      min = 1
    )
    val executorSpanQueueSize = requireIntAtLeast(
      "spark.otel.executor.spans.queue.size",
      conf.getInt("spark.otel.executor.spans.queue.size", 8192),
      min = 1
    )

    val (tracesTable, logsTable, metricsTable) = resolveTableNames(conf)

    ListenerConfig(
      endpoint = conf.get("spark.otel.exporter.otlp.endpoint", "http://localhost:4318"),
      protocol = conf.get("spark.otel.exporter.otlp.protocol", "http/protobuf"),
      exporterConnector = resolveConnector(conf),
      zerobusServerEndpoint = conf.getOption(ExporterConfigKeys.ZerobusServerEndpoint),
      zerobusWorkspaceEndpoint = conf.getOption(ExporterConfigKeys.ZerobusWorkspaceEndpoint),
      zerobusMaxInflight = zerobusMaxInflight,
      zerobusRecovery = conf.getBoolean(ExporterConfigKeys.ZerobusRecovery, defaultValue = true),
      serviceName = conf.get("spark.otel.service.name", "spark"),
      taskMode = TaskMode.parse(conf.get("spark.otel.task.mode", "full")),
      taskSamplingRate = taskSamplingRate,
      taskFirstN = taskFirstN,
      maxTaskSpansPerStage = maxTaskSpansPerStage,
      taskSchedulingDiagnosticsEnabled = conf.getBoolean("spark.otel.task.scheduling.diagnostics.enabled", defaultValue = false),
      tracesEnabled = conf.getBoolean("spark.otel.traces.enabled", defaultValue = true),
      metricsEnabled = conf.getBoolean("spark.otel.metrics.enabled", defaultValue = true),
      logsEnabled = conf.getBoolean("spark.otel.logs.enabled", defaultValue = true),
      headers = HeaderCodec.parse(conf.get("spark.otel.exporter.otlp.headers", "")),
      fanoutEndpoint = conf.getOption("spark.otel.exporter.otlp.fanout.endpoint").map(_.trim).filter(_.nonEmpty),
      fanoutProtocol = conf.get("spark.otel.exporter.otlp.fanout.protocol", conf.get("spark.otel.exporter.otlp.protocol", "http/protobuf")),
      fanoutHeaders = HeaderCodec.parse(conf.get("spark.otel.exporter.otlp.fanout.headers", "")),
      authClientId = authClientId,
      authClientSecret = authClientSecret,
      authTokenUrl = resolveConfigOrEnv(conf, env, SparkAuthTokenUrlKey, AuthTokenUrlEnvKeys),
      authScopes = conf.get("spark.otel.auth.scopes", "all-apis"),
      authToken = conf.getOption("spark.otel.auth.token"),
      authFailFast = conf.getBoolean("spark.otel.auth.fail.fast", defaultValue = false),
      databricksTracesTable = tracesTable,
      databricksLogsTable = logsTable,
      databricksMetricsTable = metricsTable,
      connectionValidate = conf.getBoolean("spark.otel.connection.validate", defaultValue = false),
      streamingEnabled = conf.getBoolean("spark.otel.streaming.enabled", defaultValue = true),
      customAttributes = parseCustomAttributes(conf),
      hostEnabled = conf.getBoolean("spark.otel.host.enabled", defaultValue = false),
      hostIntervalSeconds = hostIntervalSeconds,
      hostDiskDevices = parseCsvOption(conf, "spark.otel.host.disk.devices"),
      hostDiskDetailedMetricsEnabled = conf.getBoolean("spark.otel.host.disk.detailed.enabled", defaultValue = false),
      hostShuffleServiceEnabled = conf.getBoolean("spark.otel.host.shuffle.service.enabled", defaultValue = false),
      hostShuffleServiceDetailedMetricsEnabled =
        conf.getBoolean("spark.otel.host.shuffle.service.detailed.enabled", defaultValue = false),
      hostNetInterfaces = parseCsvOption(conf, "spark.otel.host.net.interfaces"),
      hostExecutorExtendedMetricsEnabled = conf.getBoolean("spark.otel.host.executor.extended.enabled", defaultValue = false),
      diagEnabled = conf.getBoolean("spark.otel.diag.enabled", defaultValue = false),
      diagIntervalSeconds = diagIntervalSeconds,
      diagThreadDumpEnabled = conf.getBoolean("spark.otel.diag.threadDump.enabled", defaultValue = true),
      diagThreadDumpMaxChars = diagThreadDumpMaxChars,
      diagThreadDumpIncludeInternal = conf.getBoolean("spark.otel.diag.threadDump.includeInternal", defaultValue = false),
      diagHeapHistoEnabled = conf.getBoolean("spark.otel.diag.heapHisto.enabled", defaultValue = true),
      diagHeapHistoTopN = diagHeapHistoTopN,
      diagHeapHistoLive = conf.getBoolean("spark.otel.diag.heapHisto.live", defaultValue = true),
      executorSpansEnabled = conf.getBoolean("spark.otel.executor.spans.enabled", defaultValue = false),
      executorTransport = executorTransport,
      executorSecretPropagationEnabled = conf.getBoolean("spark.otel.executor.propagate.secrets", defaultValue = false),
      logForwardingEnabled = parseLogForwardingEnabled(conf, executorTransport),
      logLevel = conf.get("spark.otel.log.level", "WARN"),
      bspScheduleDelayMs = bspScheduleDelayMs,
      bspExportTimeoutMs = bspExportTimeoutMs,
      bspMaxQueueSize = bspMaxQueueSize,
      exporterTimeoutMs = exporterTimeoutMs,
      // Default 10s (not 60s) so metrics land on short-lived job clusters.
      // Metric payloads are tiny (~1KB) — the extra flushes are negligible.
      metricReaderIntervalMs = metricReaderIntervalMs,
      listenerQueueCapacity = listenerQueueCapacity,
      executorSpanQueueSize = executorSpanQueueSize,
      taskLogSamplingRate = taskLogSamplingRate,
      debugMetricsEnabled = conf.getBoolean("spark.otel.debug.metrics.enabled", defaultValue = false),
      executorRpcOmitZeros = conf.getBoolean("spark.otel.executor.rpc.omit.zeros", defaultValue = true)
    )
  }

  private def parseExecutorTransport(conf: SparkConf): String = {
    val raw = conf
      .getOption(ExecutorTransportKey)
      .getOrElse(DriverRpcTransport)
      .trim
      .toLowerCase

    raw match {
      case DriverRpcTransport | DirectTransport => raw
      case other =>
        throw new IllegalArgumentException(
          s"Unknown executor transport: $other. Must be one of: $DirectTransport, $DriverRpcTransport"
        )
    }
  }

  private def parseLogForwardingEnabled(conf: SparkConf, executorTransport: String): Boolean = {
    // Executor log forwarding is always opt-in. No executor should open OTLP
    // connections unless the user explicitly enables it.
    conf.getBoolean(LogForwardingEnabledKey, defaultValue = false)
  }

  /**
   * Infer the exporter connector when the user hasn't set it explicitly.
   * If `spark.otel.exporter.zerobus.server.endpoint` is present the user
   * clearly wants ZeroBus, so default to `streaming_grpc` instead of `unary`.
   */
  private def resolveConnector(conf: SparkConf): ExporterConnector = {
    conf.getOption(ExporterConfigKeys.Connector) match {
      case Some(raw) => ExporterConnector.parse(raw)
      case None =>
        if (conf.getOption(ExporterConfigKeys.ZerobusServerEndpoint).exists(_.nonEmpty))
          ExporterConnector.StreamingGrpc
        else
          ExporterConnector.Unary
    }
  }

  private val DestinationKey = "spark.otel.databricks.destination"

  /**
   * Resolve table names from either explicit per-signal keys or the shorthand destination key.
   * Explicit keys take precedence. The destination key expects "catalog.schema" and derives
   * conventional table names: otel_spans, otel_logs, otel_metrics.
   */
  private def resolveTableNames(conf: SparkConf): (Option[String], Option[String], Option[String]) = {
    val explicitTraces = conf.getOption("spark.otel.databricks.traces.table")
    val explicitLogs = conf.getOption("spark.otel.databricks.logs.table")
    val explicitMetrics = conf.getOption("spark.otel.databricks.metrics.table")

    conf.getOption(DestinationKey) match {
      case Some(dest) =>
        val parts = dest.split('.')
        require(
          parts.length == 2 && parts.forall(_.nonEmpty),
          s"$DestinationKey must be in 'catalog.schema' format, got: $dest"
        )
        val prefix = dest // "catalog.schema"
        (
          explicitTraces.orElse(Some(s"$prefix.otel_spans")),
          explicitLogs.orElse(Some(s"$prefix.otel_logs")),
          explicitMetrics.orElse(Some(s"$prefix.otel_metrics"))
        )
      case None =>
        (explicitTraces, explicitLogs, explicitMetrics)
    }
  }

  private val ResourceAttrPrefix = "spark.otel.resource.attributes."

  private def resolveConfigOrEnv(
      conf: SparkConf,
      env: collection.Map[String, String],
      sparkKey: String,
      envKeys: Seq[String]
  ): Option[String] = {
    conf.getOption(sparkKey).map(_.trim).filter(_.nonEmpty).orElse {
      envKeys.iterator
        .flatMap(key => env.get(key).map(_.trim).filter(_.nonEmpty))
        .toSeq
        .headOption
    }
  }

  private def warnIfPartialOAuth(authClientId: Option[String], authClientSecret: Option[String]): Unit = {
    if (authClientId.isDefined != authClientSecret.isDefined) {
      logWarning(
        "spark.otel.auth.client.id and spark.otel.auth.client.secret must both be set for OAuth."
      )
    }
  }

  private def parseCustomAttributes(conf: SparkConf): Map[String, String] = {
    conf.getAll
      .filter(_._1.startsWith(ResourceAttrPrefix))
      .map { case (k, v) => k.stripPrefix(ResourceAttrPrefix) -> v }
      .toMap
  }

  private def requireUnitInterval(key: String, value: Double): Double = {
    require(value >= 0.0 && value <= 1.0, s"$key must be in [0.0, 1.0], got $value")
    value
  }

  private def requireIntAtLeast(key: String, value: Int, min: Int): Int = {
    require(value >= min, s"$key must be >= $min, got $value")
    value
  }

  private def requireLongAtLeast(key: String, value: Long, min: Long): Long = {
    require(value >= min, s"$key must be >= $min, got $value")
    value
  }

  private def parseCsvOption(conf: SparkConf, key: String): Option[Seq[String]] =
    conf.getOption(key)
      .map(_.split(",").iterator.map(_.trim).filter(_.nonEmpty).toSeq)
      .filter(_.nonEmpty)
}
