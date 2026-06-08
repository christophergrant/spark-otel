package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.diag.DiagCollector
import com.databrickslabs.otel.spark.metrics.{DebugMetricsRegistry, MetricsRecorder, MetricsRegistry, OtelHolder}
import com.databrickslabs.otel.spark.task.{AdaptiveTaskSampler, TaskLogEmitter, TaskSpanEmitter}
import com.databrickslabs.otel.spark.trace.{JobSpanHandler, SpanManager, SqlSpanHandler, StageSpanHandler, TraceContextRegistry}
import com.databrickslabs.otel.spark.auth.ConnectionValidator
import com.databrickslabs.otel.spark.databricks.DatabricksDetector
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.logs.Severity
import org.apache.spark.scheduler._

import java.time.Instant
import java.util.concurrent.{ConcurrentHashMap, Executors, ScheduledExecutorService, ThreadLocalRandom, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.internal.Logging

/**
 * The real OTel event processor. Runs on the dedicated "otel" listener bus queue.
 *
 * All OTel SDK classes are loaded here — never on the shared queue thread.
 * Spark dispatches events to all queues, so this receives every event
 * independently of [[OtelSparkListener]].
 */
class OtelEventProcessor private (
    config: ListenerConfig,
    otelOpt: Option[OtelSetup],
    sparkUiUrl: Option[String] = None,
    val debugMetrics: Option[DebugMetricsRegistry] = None,
    sparkConf: Option[org.apache.spark.SparkConf] = None
) extends SparkListener with Logging {

  private val spanManagerOpt: Option[SpanManager] = otelOpt.map(o => new SpanManager(o.tracer, sparkUiUrl))
  private val sqlSpanHandlerOpt: Option[SqlSpanHandler] = spanManagerOpt.map(new SqlSpanHandler(_))
  private val jobSpanHandlerOpt: Option[JobSpanHandler] = spanManagerOpt.map(new JobSpanHandler(_))
  private val stageSpanHandlerOpt: Option[StageSpanHandler] = spanManagerOpt.map(new StageSpanHandler(_))
  private val taskLogEmitterOpt: Option[TaskLogEmitter] = for {
    otel <- otelOpt
    spanManager <- spanManagerOpt
  } yield new TaskLogEmitter(otel.logger, spanManager, config.taskSchedulingDiagnosticsEnabled)
  private val taskSpanEmitterOpt: Option[TaskSpanEmitter] = for {
    otel <- otelOpt
    spanManager <- spanManagerOpt
  } yield new TaskSpanEmitter(otel.tracer, spanManager, config.taskSchedulingDiagnosticsEnabled)
  private val adaptiveTaskSampler: AdaptiveTaskSampler = new AdaptiveTaskSampler(config)
  private val metricsRecorderOpt: Option[MetricsRecorder] =
    otelOpt.map(o => new MetricsRecorder(new MetricsRegistry(o.meter), spanManagerOpt))
  private val diagCollectorOpt: Option[DiagCollector] =
    if (config.diagEnabled && config.logsEnabled) otelOpt.map(o => new DiagCollector(config, o.logger)) else None

  // Bounded: if jobs never end (extremely rare), evict oldest entries to prevent unbounded growth.
  private val jobStartTimes = new ConcurrentHashMap[Int, Long]()
  private val MaxTrackedJobs = 10000

  // Health monitoring counters (Fix 6)
  private val sqlCount = new AtomicLong(0)
  private val jobCount = new AtomicLong(0)
  private val stageCount = new AtomicLong(0)
  private val taskCount = new AtomicLong(0)
  private val sqlReported = new AtomicLong(0)
  private val jobReported = new AtomicLong(0)
  private val stageReported = new AtomicLong(0)
  private val taskReported = new AtomicLong(0)
  private val lastTaskLogFlushMs = new AtomicLong(0)

  @volatile private var healthScheduler: ScheduledExecutorService = _

  /** Whether the OTel SDK was successfully initialized. */
  def isHealthy: Boolean = otelOpt.isDefined

  private def emitAppLog(body: String, timeMs: Long, extraAttrs: Attributes): Unit = {
    otelOpt.foreach { otel =>
      otel.logger
        .logRecordBuilder()
        .setSeverity(Severity.INFO)
        .setSeverityText("INFO")
        .setBody(body)
        .setTimestamp(Instant.ofEpochMilli(timeMs))
        .setAllAttributes(extraAttrs)
        .emit()
    }
  }

  /** Emit a single log record with Spark/cluster configuration at session start. */
  private def emitConfigSnapshot(timeMs: Long): Unit = {
    val conf = sparkConf.getOrElse(return)
    val attrs = Attributes.builder()
      .put("event.name", "spark.config.snapshot")

    // Cluster sizing
    def putOpt(attrKey: String, confKeys: String*): Unit =
      confKeys.iterator.flatMap(conf.getOption).find(_.nonEmpty).foreach(attrs.put(attrKey, _))

    putOpt("spark.executor.memory", "spark.executor.memory")
    putOpt("spark.driver.memory", "spark.driver.memory")
    putOpt("spark.executor.cores", "spark.executor.cores")
    putOpt("spark.driver.cores", "spark.driver.cores")
    putOpt("spark.executor.instances", "spark.executor.instances")
    putOpt("spark.num.workers",
      "spark.databricks.clusterUsageTags.clusterWorkers",
      "spark.databricks.clusterUsageTags.clusterTargetWorkers")
    putOpt("spark.node.type",
      "spark.databricks.clusterUsageTags.clusterNodeType",
      "spark.databricks.clusterUsageTags.clusterWorkerNodeType")
    putOpt("spark.driver.node.type",
      "spark.databricks.clusterUsageTags.driverNodeType",
      "spark.databricks.clusterUsageTags.clusterDriverNodeType")

    // Memory tuning
    putOpt("spark.memory.fraction", "spark.memory.fraction")
    putOpt("spark.memory.storageFraction", "spark.memory.storageFraction")
    putOpt("spark.memory.offHeap.enabled", "spark.memory.offHeap.enabled")
    putOpt("spark.memory.offHeap.size", "spark.memory.offHeap.size")

    // Shuffle & parallelism
    putOpt("spark.sql.shuffle.partitions", "spark.sql.shuffle.partitions")
    putOpt("spark.default.parallelism", "spark.default.parallelism")
    putOpt("spark.sql.adaptive.enabled", "spark.sql.adaptive.enabled")
    putOpt("spark.sql.adaptive.skewJoin.enabled", "spark.sql.adaptive.skewJoin.enabled")
    putOpt("spark.sql.autoBroadcastJoinThreshold", "spark.sql.autoBroadcastJoinThreshold")

    // Runtime
    putOpt("spark.version", "spark.databricks.clusterUsageTags.sparkVersion")
    putOpt("spark.databricks.photon.enabled",
      "spark.databricks.photon.enabled",
      "spark.databricks.clusterUsageTags.photonEnabled")
    putOpt("spark.databricks.clusterUsageTags.autoTerminationMinutes",
      "spark.databricks.clusterUsageTags.autoTerminationMinutes")

    // Container / Docker
    putOpt("spark.databricks.container.image",
      "spark.databricks.clusterUsageTags.containerImage",
      "spark.databricks.containerServices.image")
    putOpt("spark.databricks.container.registry",
      "spark.databricks.clusterUsageTags.containerRegistry")

    emitAppLog("Spark configuration snapshot", timeMs, attrs.build())
  }

  override def onApplicationStart(event: SparkListenerApplicationStart): Unit = {
    logInfo(s"OtelEventProcessor.onApplicationStart — otel=${if (otelOpt.isDefined) "initialized" else "NULL"}, " +
      s"app=${event.appName}, id=${event.appId.getOrElse("unknown")}")
    otelOpt.foreach { otel =>
      OtelHolder.set(
        otel.logger,
        otel.meter,
        executionId => spanManagerOpt.flatMap(_.getSqlContext(executionId))
      )
    }
    val attrs = Attributes.builder()
      .put("spark.app.name", event.appName)
      .put("spark.app.id", event.appId.getOrElse("unknown"))
      .put("event.name", "application.start")
    Option(event.sparkUser).map(_.trim).filter(_.nonEmpty).foreach(user => attrs.put("spark.user", user))
    emitAppLog(
      s"Spark application started: ${event.appName} (${event.appId.getOrElse("unknown")})",
      event.time,
      attrs.build()
    )
    emitConfigSnapshot(event.time)
    diagCollectorOpt.foreach(_.start())
    if (config.taskLogSamplingRate >= 1.0) {
      logInfo("Task log sampling rate is 1.0 (all tasks). For large jobs, consider lowering " +
        "spark.otel.task.logs.sampling.rate (e.g. 0.1) to reduce log volume.")
    } else {
      logInfo(s"Task log sampling rate: ${config.taskLogSamplingRate} (failed tasks always emitted)")
    }
    startHealthLogger()
  }

  /** Log a periodic health summary every 5 minutes. */
  private def startHealthLogger(): Unit = {
    if (otelOpt.isEmpty) return
    val exec = Executors.newSingleThreadScheduledExecutor { r =>
      val t = new Thread(r, "otel-health")
      t.setDaemon(true)
      t
    }
    healthScheduler = exec
    exec.scheduleAtFixedRate(() => {
      logInfo(s"Active — ${sqlCount.get} SQL, ${jobCount.get} jobs, " +
        s"${stageCount.get} stages, ${taskCount.get} tasks processed")
      debugMetrics.foreach { dm =>
        val eventTypeAttr = (typ: String) => Attributes.builder().put("event.type", typ).build()
        addCounterDelta(sqlCount, sqlReported, delta => dm.listenerEventsProcessed.add(delta, eventTypeAttr("sql")))
        addCounterDelta(jobCount, jobReported, delta => dm.listenerEventsProcessed.add(delta, eventTypeAttr("job")))
        addCounterDelta(stageCount, stageReported, delta => dm.listenerEventsProcessed.add(delta, eventTypeAttr("stage")))
        addCounterDelta(taskCount, taskReported, delta => dm.listenerEventsProcessed.add(delta, eventTypeAttr("task")))
      }
    }, 5, 5, TimeUnit.MINUTES)
  }

  private def addCounterDelta(counter: AtomicLong, lastReported: AtomicLong, add: Long => Unit): Unit = {
    val now = counter.get()
    val prev = lastReported.getAndSet(now)
    val delta = now - prev
    if (delta > 0) add(delta)
  }

  override def onApplicationEnd(event: SparkListenerApplicationEnd): Unit = {
    if (healthScheduler != null) {
      healthScheduler.shutdown()
      healthScheduler = null
    }
    val attrsBuilder = Attributes.builder().put("event.name", "application.end")
    event.exitCode.foreach(code => attrsBuilder.put("spark.app.exit_code", code.toLong))
    emitAppLog("Spark application ended", event.time, attrsBuilder.build())
    diagCollectorOpt.foreach(_.stop())
    val orphaned = spanManagerOpt.map(_.drainOrphanedSpans()).getOrElse(0)
    logInfo(s"Shutting down — final totals: ${sqlCount.get} SQL, ${jobCount.get} jobs, " +
      s"${stageCount.get} stages, ${taskCount.get} tasks" +
      (if (orphaned > 0) s" ($orphaned orphaned spans force-ended)" else ""))
    OtelHolder.clear()
    // Flush but don't shutdown — let the JVM shutdown hook handle final cleanup.
    // Calling shutdown() here races with Spark's event log writer, which also
    // flushes during SparkContext.stop(). If we close the SDK too early,
    // Spark's event log persistence can fail, breaking the Spark UI.
    otelOpt.foreach(_.forceFlush())
  }

  override def onOtherEvent(event: SparkListenerEvent): Unit = {
    if (otelOpt.isEmpty) return
    try {
      event match {
        case e: org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart =>
          sqlCount.incrementAndGet()
          if (config.tracesEnabled) sqlSpanHandlerOpt.foreach(_.onSqlStart(e))
        case e: org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd =>
          if (config.tracesEnabled) sqlSpanHandlerOpt.foreach(_.onSqlEnd(e))
        case _ => handleCatalogEvent(event)
      }
    } catch {
      case _: NoClassDefFoundError =>
    }
  }

  /** Handle catalog DDL events (post-events only). Legacy SessionCatalog only — V2/Unity Catalog may not fire these. */
  private def handleCatalogEvent(event: SparkListenerEvent): Unit = {
    if (!config.logsEnabled) return
    try {
      event match {
        case e: org.apache.spark.sql.catalyst.catalog.CreateTableEvent =>
          emitCatalogLog("catalog.table.created", e.database, Some(e.name))
        case e: org.apache.spark.sql.catalyst.catalog.DropTableEvent =>
          emitCatalogLog("catalog.table.dropped", e.database, Some(e.name))
        case e: org.apache.spark.sql.catalyst.catalog.AlterTableEvent =>
          emitCatalogLog("catalog.table.altered", e.database, Some(e.name))
        case e: org.apache.spark.sql.catalyst.catalog.RenameTableEvent =>
          emitCatalogLog("catalog.table.renamed", e.database, Some(e.name))
        case e: org.apache.spark.sql.catalyst.catalog.CreateDatabaseEvent =>
          emitCatalogLog("catalog.database.created", e.database, None)
        case e: org.apache.spark.sql.catalyst.catalog.DropDatabaseEvent =>
          emitCatalogLog("catalog.database.dropped", e.database, None)
        case _ =>
      }
    } catch {
      case _: NoClassDefFoundError =>
    }
  }

  private def emitCatalogLog(eventName: String, database: String, tableName: Option[String]): Unit = {
    val attrsBuilder = Attributes.builder()
      .put("event.name", eventName)
      .put("spark.catalog.database", database)
    tableName.foreach(t => attrsBuilder.put("spark.catalog.table", t))

    val body = tableName match {
      case Some(t) => s"$eventName: $database.$t"
      case None    => s"$eventName: $database"
    }

    otelOpt.foreach { otel =>
      otel.logger
        .logRecordBuilder()
        .setSeverity(Severity.INFO)
        .setSeverityText("INFO")
        .setBody(body)
        .setTimestamp(Instant.now())
        .setAllAttributes(attrsBuilder.build())
        .emit()
    }
  }

  override def onJobStart(event: SparkListenerJobStart): Unit = {
    if (otelOpt.isEmpty) return
    jobCount.incrementAndGet()
    if (jobStartTimes.size() > MaxTrackedJobs) {
      // Evict oldest entries — shouldn't happen in normal operation, but prevents
      // unbounded growth if jobs never emit onJobEnd (e.g. cancelled jobs).
      val oldest = jobStartTimes.entrySet().stream()
        .sorted(java.util.Comparator.comparingLong[java.util.Map.Entry[Int, Long]](_.getValue))
        .limit(MaxTrackedJobs / 2)
        .map(_.getKey)
        .toArray
      oldest.foreach(k => jobStartTimes.remove(k.asInstanceOf[Int]))
    }
    jobStartTimes.put(event.jobId, event.time)
    if (config.tracesEnabled) jobSpanHandlerOpt.foreach(_.onJobStart(event))
  }

  override def onJobEnd(event: SparkListenerJobEnd): Unit = {
    if (otelOpt.isEmpty) return
    if (config.tracesEnabled) jobSpanHandlerOpt.foreach(_.onJobEnd(event))
    if (config.metricsEnabled) {
      val startTime: java.lang.Long = jobStartTimes.remove(event.jobId)
      if (startTime != null) metricsRecorderOpt.foreach(_.recordJobDuration(event, startTime.longValue()))
    }
    spanManagerOpt.foreach(_.cleanupJob(event.jobId))
    maybeForceFlushTaskLogs(event.time)
  }

  private def maybeForceFlushTaskLogs(nowMs: Long): Unit = {
    if (!config.taskLogsRequireLowLatency || otelOpt.isEmpty) return

    val lastFlush = lastTaskLogFlushMs.get()
    if (nowMs - lastFlush < 1000L) return

    if (lastTaskLogFlushMs.compareAndSet(lastFlush, nowMs)) {
      try {
        otelOpt.foreach(_.forceFlushLogs())
      } catch {
        case e: Exception =>
          logWarning(s"Failed to force flush task logs after job completion: ${e.getMessage}")
      }
    }
  }

  override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit = {
    if (otelOpt.isEmpty) return
    stageCount.incrementAndGet()
    if (config.tracesEnabled) {
      stageSpanHandlerOpt.foreach(_.onStageSubmitted(event))
      // Register trace context for executor log correlation (OtelLogPlugin RPC)
      val info = event.stageInfo
      spanManagerOpt.foreach(_.getStageContext(info.stageId, info.attemptNumber()).foreach { ctx =>
        TraceContextRegistry.register(
          info.stageId, info.attemptNumber(),
          TraceContextRegistry.formatTraceparent(ctx))
      })
    }
  }

  override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
    if (otelOpt.isEmpty) return
    if (config.tracesEnabled) stageSpanHandlerOpt.foreach(_.onStageCompleted(event))
    if (config.metricsEnabled) metricsRecorderOpt.foreach(_.recordStageMetrics(event))
    TraceContextRegistry.remove(event.stageInfo.stageId, event.stageInfo.attemptNumber())
    adaptiveTaskSampler.cleanupStage(event.stageInfo.stageId, event.stageInfo.attemptNumber())
  }

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
    if (otelOpt.isEmpty) return
    taskCount.incrementAndGet()
    if (config.logsEnabled) {
      val failed = event.taskInfo != null && event.taskInfo.failed
      if (failed || config.taskLogSamplingRate >= 1.0 ||
          ThreadLocalRandom.current().nextDouble() < config.taskLogSamplingRate) {
        taskLogEmitterOpt.foreach(_.emit(event))
      }
    }
    if (config.metricsEnabled) metricsRecorderOpt.foreach(_.recordTaskMetrics(event))
    // Skip driver-side task spans when executor spans are active (avoids duplicates)
    if (config.tracesEnabled && !config.executorSpansEnabled && event.taskInfo != null) {
      config.taskMode match {
        case TaskMode.Full => taskSpanEmitterOpt.foreach(_.emit(event))
        case TaskMode.Hybrid =>
          if (adaptiveTaskSampler.shouldEmitSpan(event.stageId, event.stageAttemptId, event.taskInfo.failed, event.taskInfo.duration))
            taskSpanEmitterOpt.foreach(_.emit(event))
        case TaskMode.Logs =>
      }
    }
  }

  override def onExecutorAdded(event: SparkListenerExecutorAdded): Unit = {
    if (otelOpt.isEmpty) return
    if (config.metricsEnabled) metricsRecorderOpt.foreach(_.executorAdded(event.executorId))
    if (config.logsEnabled) {
      val attrs = Attributes.builder()
        .put("event.name", "executor.added")
        .put("spark.executor.id", event.executorId)
        .put("spark.executor.host", event.executorInfo.executorHost)
        .put("spark.executor.cores", event.executorInfo.totalCores.toLong)
        .build()
      otelOpt.foreach { otel =>
        otel.logger.logRecordBuilder()
          .setSeverity(io.opentelemetry.api.logs.Severity.INFO)
          .setSeverityText("INFO")
          .setBody(s"Executor ${event.executorId} added on ${event.executorInfo.executorHost}")
          .setTimestamp(Instant.ofEpochMilli(event.time))
          .setAllAttributes(attrs)
          .emit()
      }
    }
  }

  override def onExecutorRemoved(event: SparkListenerExecutorRemoved): Unit = {
    if (otelOpt.isEmpty) return
    if (config.metricsEnabled) metricsRecorderOpt.foreach(_.executorRemoved(event.executorId))
    if (config.logsEnabled) {
      val attrs = Attributes.builder()
        .put("event.name", "executor.removed")
        .put("spark.executor.id", event.executorId)
        .put("spark.executor.removal_reason", event.reason)
        .build()
      otelOpt.foreach { otel =>
        otel.logger.logRecordBuilder()
          .setSeverity(io.opentelemetry.api.logs.Severity.INFO)
          .setSeverityText("INFO")
          .setBody(s"Executor ${event.executorId} removed: ${event.reason}")
          .setTimestamp(Instant.ofEpochMilli(event.time))
          .setAllAttributes(attrs)
          .emit()
      }
    }
  }
}

object OtelEventProcessor extends Logging {
  val QueueName = "otel"

  /** Production: create from config + app start event, with optional SparkConf for Databricks detection. */
  def create(config: ListenerConfig, event: SparkListenerApplicationStart, sparkConf: Option[org.apache.spark.SparkConf] = None): OtelEventProcessor = {
    val appName = event.appName
    val appId = event.appId.getOrElse("unknown")

    val validationEndpoint = resolveValidationEndpoint(config, sparkConf)
    val validationConfig =
      if (validationEndpoint == config.endpoint) config
      else config.copy(endpoint = validationEndpoint)

    if (validationConfig.connectionValidate) {
      logInfo(s"Validating OTLP endpoint connectivity (endpoint=$validationEndpoint)...")
      val validationAuth = OtelSetup.resolveAuthForEndpoint(validationConfig, validationEndpoint, sparkConf)
      ConnectionValidator.validate(validationConfig, validationAuth)
      logInfo("OTLP endpoint validation succeeded")
    }
    val otelOpt = try {
      Some(
        OtelSetup.createWithConf(
          config,
          appName,
          appId,
          sparkConf,
          sparkUser = Option(event.sparkUser)
        )
      )
    } catch {
      case e: Exception =>
        if (config.authFailFast) throw e
        logError(s"Failed to init OTel SDK: ${e.getMessage}", e)
        None
    }
    // Detect Spark UI URL for deep-linking from SQL spans
    val sparkUiUrl = sparkConf.flatMap { conf =>
      conf.getOption("spark.org.apache.hadoop.yarn.server.webproxy.amfilter.AmIpFilter.param.PROXY_URI_BASES")
        .orElse(conf.getOption("spark.ui.proxyBase").map(base => s"http://localhost:4040$base"))
    }
    val dbgMetrics = otelOpt.flatMap(_.debugMetrics)
    new OtelEventProcessor(config, otelOpt, sparkUiUrl, dbgMetrics, sparkConf)
  }

  /** Testing: inject pre-built OtelSetup. */
  private[spark] def forTesting(config: ListenerConfig, otel: OtelSetup): OtelEventProcessor =
    new OtelEventProcessor(config, Option(otel))

  private def resolveValidationEndpoint(
      config: ListenerConfig,
      sparkConf: Option[org.apache.spark.SparkConf]
  ): String = {
    if (config.endpoint == "http://localhost:4318") {
      sparkConf.flatMap(DatabricksDetector.resolveEndpoint).getOrElse(config.endpoint)
    } else {
      config.endpoint
    }
  }
}
