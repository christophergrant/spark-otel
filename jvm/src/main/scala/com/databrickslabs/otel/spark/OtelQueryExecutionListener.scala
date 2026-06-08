package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.trace.DatabricksRunContext
import io.opentelemetry.api.common.{Attributes, AttributesBuilder}
import io.opentelemetry.api.logs.{LogRecordBuilder, Logger, Severity}
import io.opentelemetry.api.trace.{Span, SpanContext, TraceFlags, TraceState}
import io.opentelemetry.context.Context
import org.apache.spark.SparkConf
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.util.QueryExecutionListener

import java.time.Instant
import java.util.concurrent.{Executors, TimeUnit}
import scala.jdk.CollectionConverters._

/**
 * QueryExecutionListener that emits OTel log records for SQL
 * query executions. Captures the action name (collect, save, count, etc.),
 * nanosecond duration, and failure context — complementary to the SQL spans
 * from SparkListenerSQLExecutionStart.
 *
 * Registered via:
 * {{{
 * spark.sql.queryExecutionListeners=com.databrickslabs.otel.spark.OtelQueryExecutionListener
 * }}}
 *
 * Uses [[OtelHolder]] for lazy SDK access (same pattern as
 * [[OtelStreamingQueryListener]]).
 */
class OtelQueryExecutionListener(conf: SparkConf) extends QueryExecutionListener {

  private val config: ListenerConfig = ListenerConfig.fromSparkConf(conf)

  @volatile private var logger: Logger = _
  @volatile private var initialized: Boolean = false

  private def ensureInitialized(): Boolean = {
    if (initialized) return true
    synchronized {
      if (initialized) return true
      OtelHolder.get() match {
        case Some(components) =>
          logger = components.logger
          initialized = true
          true
        case None => false
      }
    }
  }

  override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
    if (!ensureInitialized()) return

    if (config.logsEnabled) {
      val executionId = sqlExecutionId(qe)
      val delta = detectDeltaLog(qe)

      val attrs = Attributes.builder()
        .put("event.name", "sql.query.success")
        .put("spark.sql.action", funcName)
        .put("spark.sql.duration_ns", durationNs)
        .put("spark.sql.reads_delta_log", delta.readsDeltaLog)
      executionId.foreach(attrs.put("spark.sql.execution.id", _))
      OtelQueryExecutionListener.currentDatabricksRunContext(qe).foreach(_.putAttributes(attrs))
      if (delta.readsDeltaLog) {
        attrs.put("spark.sql.delta_log.scan_count", delta.deltaLogNodeCount.toLong)
        attrs.put("spark.sql.total_scan_count", delta.totalScanNodes.toLong)
      }
      if (delta.tablePaths.nonEmpty) {
        attrs.put("spark.sql.delta_log.tables", delta.tablePaths.mkString(","))
      }

      // Forward user-defined observed metrics from DataFrame.observe()
      extractObservedMetrics(qe, attrs)

      emitQueryLog(qe, executionId, Severity.INFO, "INFO", qe.simpleString, attrs)

      // Emit each observation as a separate log record for easy querying
      emitObservedMetricLogs(qe, funcName, executionId)
    }

  }

  override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {
    if (!ensureInitialized()) return

    if (config.logsEnabled) {
      val executionId = sqlExecutionId(qe)
      val errorMsg = if (exception.getMessage != null) {
        val msg = exception.getMessage
        if (msg.length > 1024) msg.substring(0, 1024) + "..." else msg
      } else ""

      val attrs = Attributes.builder()
        .put("event.name", "sql.query.failure")
        .put("spark.sql.action", funcName)
        .put("spark.sql.error", errorMsg)
        // Failed plans may be unresolved or otherwise unavailable; do not re-analyze
        // them in the telemetry path.
        .put("spark.sql.reads_delta_log", false)
      executionId.foreach(attrs.put("spark.sql.execution.id", _))
      OtelQueryExecutionListener.currentDatabricksRunContext(qe).foreach(_.putAttributes(attrs))

      val body = s"${exception.getClass.getName}: $errorMsg"

      emitQueryLog(qe, executionId, Severity.ERROR, "ERROR", body, attrs)
    }
  }

  /**
   * Extract user-defined observed metrics from DataFrame.observe() and add them
   * as attributes (spark.sql.observed.{name}.{field}) on the query log record.
   */
  private def extractObservedMetrics(qe: QueryExecution, attrs: AttributesBuilder): Unit = {
    try {
      val observed = qe.observedMetrics
      if (observed == null || observed.isEmpty) return
      attrs.put("spark.sql.observed.count", observed.size.toLong)
      observed.foreach { case (name, row) =>
        if (row != null && row.schema != null) {
          row.schema.fields.zipWithIndex.foreach { case (field, idx) =>
            if (!row.isNullAt(idx)) {
              val key = s"spark.sql.observed.$name.${field.name}"
              OtelQueryExecutionListener.putObservedMetricValue(attrs, key, row.get(idx))
            }
          }
        }
      }
    } catch {
      case _: Exception => // observedMetrics may not be available on all Spark versions
    }
  }

  /**
   * Emit each DataFrame.observe() observation as a separate log record.
   * This makes observed metrics independently queryable in the telemetry backend.
   */
  private def emitObservedMetricLogs(qe: QueryExecution, funcName: String, executionId: Option[Long]): Unit = {
    try {
      val observed = qe.observedMetrics
      if (observed == null || observed.isEmpty) return
      observed.foreach { case (name, row) =>
        if (row != null && row.schema != null) {
          val attrs = Attributes.builder()
            .put("event.name", "sql.observed_metrics")
            .put("spark.sql.action", funcName)
            .put("spark.sql.observed.name", name)
          executionId.foreach(attrs.put("spark.sql.execution.id", _))
          OtelQueryExecutionListener.currentDatabricksRunContext(qe).foreach(_.putAttributes(attrs))
          row.schema.fields.zipWithIndex.foreach { case (field, idx) =>
            if (!row.isNullAt(idx)) {
              val key = s"spark.sql.observed.$name.${field.name}"
              OtelQueryExecutionListener.putObservedMetricValue(attrs, key, row.get(idx))
            }
          }
          emitQueryLog(qe, executionId, Severity.INFO, "INFO", s"Observed metrics: $name", attrs)
        }
      }
    } catch {
      case _: Exception => // observedMetrics may not be available on all Spark versions
    }
  }

  private def emitQueryLog(
      qe: QueryExecution,
      executionId: Option[Long],
      severity: Severity,
      severityText: String,
      body: String,
      attrs: AttributesBuilder
  ): Unit = {
    val emittedAt = Instant.now()
    val builtAttrs = attrs.build()
    val fallbackContext = OtelQueryExecutionListener.currentTraceContext(qe)

    executionId.flatMap(OtelHolder.getSqlContext) match {
      case Some(sqlContext) =>
        OtelQueryExecutionListener.emitLog(logger, severity, severityText, body, builtAttrs, emittedAt, Some(sqlContext))
      case None =>
        fallbackContext match {
          case some @ Some(_) =>
            OtelQueryExecutionListener.emitLog(logger, severity, severityText, body, builtAttrs, emittedAt, some)
          case None =>
            executionId match {
              case Some(execId) =>
                OtelQueryExecutionListener.emitWhenSqlContextReady(
                  logger = logger,
                  executionId = execId,
                  severity = severity,
                  severityText = severityText,
                  body = body,
                  attrs = builtAttrs,
                  timestamp = emittedAt,
                  fallbackContext = None
                )
              case None =>
                OtelQueryExecutionListener.emitLog(logger, severity, severityText, body, builtAttrs, emittedAt, None)
            }
        }
    }
  }

  private def sqlExecutionId(qe: QueryExecution): Option[Long] =
    try Option(qe).map(_.id)
    catch {
      case _: NoSuchMethodError | _: AbstractMethodError | _: UnsupportedOperationException => None
    }

  private case class DeltaLogInfo(
      readsDeltaLog: Boolean,
      deltaLogNodeCount: Int,
      totalScanNodes: Int,
      tablePaths: Seq[String]
  )

  /**
   * Walk the physical plan tree to detect delta log scans.
   *
   * Uses a two-pass approach for efficiency:
   * 1. Collect leaf nodes (cheap — just tree traversal, no serialization)
   * 2. For FileSourceScanLike nodes, inspect rootPaths via the relation's
   *    FileIndex (structured API, no toString)
   * 3. For other node types (ExistingRDD, etc.), fall back to nodeName check
   *    which is a single string field, not a full serialization
   *
   * Short-circuits: once a non-delta-log scan is found, we know this is a
   * "mixed" query (both data + metadata). We still count all delta log nodes
   * but skip expensive path extraction on remaining nodes.
   */
  private def detectDeltaLog(qe: QueryExecution): DeltaLogInfo = {
    try {
      val plan = qe.executedPlan
      if (plan == null) return DeltaLogInfo(false, 0, 0, Seq.empty)

      val leaves = plan.collectLeaves()
      val totalScans = leaves.size
      if (totalScans == 0) return DeltaLogInfo(false, 0, 0, Seq.empty)

      var deltaLogCount = 0
      val tablePaths = new scala.collection.mutable.LinkedHashSet[String]()

      for (leaf <- leaves) {
        val isDelta = leaf match {
          case fs: org.apache.spark.sql.execution.FileSourceScanLike =>
            // Structured path: check rootPaths from the FileIndex
            try {
              val roots = fs.relation.location.rootPaths
              val hasDeltaLog = roots.exists(_.toString.contains("_delta_log"))
              if (hasDeltaLog && tablePaths.size < 10) {
                roots.foreach { p =>
                  val ps = p.toString
                  val idx = ps.indexOf("/_delta_log")
                  if (idx > 0) tablePaths += ps.substring(0, idx)
                }
              }
              hasDeltaLog
            } catch {
              case _: Exception | _: LinkageError =>
                // rootPaths() may fail on some custom FileIndex implementations
                leaf.nodeName.contains("_delta_log") || leaf.nodeName.contains("Delta Table State")
            }
          case _ =>
            // Other leaf types (ExistingRDD, LocalTableScan, etc.):
            // nodeName is a cheap string field — check for delta log indicators
            val name = leaf.nodeName
            name.contains("_delta_log") || name.contains("Delta Table State")
        }
        if (isDelta) deltaLogCount += 1
      }

      DeltaLogInfo(
        readsDeltaLog = deltaLogCount > 0,
        deltaLogNodeCount = deltaLogCount,
        totalScanNodes = totalScans,
        tablePaths = tablePaths.toSeq.take(10)
      )
    } catch {
      case _: Exception | _: LinkageError => DeltaLogInfo(false, 0, 0, Seq.empty)
    }
  }
}

object OtelQueryExecutionListener {

  private val TraceparentKey = "traceparent"
  private val JobTagsKey = "spark.job.tags"
  private val SqlContextRetryDelayMillis = 50L
  private val SqlContextRetryBudgetMillis = 2000L
  private val DeferredLogExecutor = Executors.newSingleThreadScheduledExecutor { runnable =>
    val thread = new Thread(runnable, "otel-qel-log-emitter")
    thread.setDaemon(true)
    thread
  }

  private[spark] def putObservedMetricValue(attrs: AttributesBuilder, key: String, value: Any): Unit = value match {
    case null =>
    case b: java.lang.Boolean => attrs.put(key, b.booleanValue())
    case n: java.lang.Byte => attrs.put(key, n.longValue())
    case n: java.lang.Short => attrs.put(key, n.longValue())
    case n: java.lang.Integer => attrs.put(key, n.longValue())
    case n: java.lang.Long => attrs.put(key, n.longValue())
    case n: java.lang.Float => attrs.put(key, n.doubleValue())
    case n: java.lang.Double => attrs.put(key, n.doubleValue())
    case n: java.math.BigInteger if n.bitLength() <= 63 => attrs.put(key, n.longValue())
    case n: java.math.BigInteger => attrs.put(key, n.toString)
    case n: java.math.BigDecimal => attrs.put(key, n.toPlainString)
    case n: scala.math.BigDecimal => attrs.put(key, n.bigDecimal.toPlainString)
    case d: org.apache.spark.sql.types.Decimal => attrs.put(key, d.toJavaBigDecimal.toPlainString)
    case n: java.lang.Number => attrs.put(key, n.doubleValue())
    case other => attrs.put(key, other.toString)
  }

  private[spark] def currentTraceContext(qe: QueryExecution): Option[Context] =
    extractTraceparent(currentSessionTags(qe))
      .orElse(currentLocalPropertyTraceContext(qe))

  private[spark] def currentDatabricksRunContext(qe: QueryExecution): Option[DatabricksRunContext] =
    DatabricksRunContext.extractFromTags(currentSessionTags(qe))
      .orElse(currentLocalPropertyRunContext(qe))

  private[spark] def emitWhenSqlContextReady(
      logger: Logger,
      executionId: Long,
      severity: Severity,
      severityText: String,
      body: String,
      attrs: Attributes,
      timestamp: Instant,
      fallbackContext: Option[Context]
  ): Unit = {
    val deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SqlContextRetryBudgetMillis)

    def attemptEmit(): Unit = {
      OtelHolder.getSqlContext(executionId) match {
        case some @ Some(_) =>
          emitLog(logger, severity, severityText, body, attrs, timestamp, some)
        case None if System.nanoTime() >= deadlineNanos =>
          emitLog(logger, severity, severityText, body, attrs, timestamp, fallbackContext)
        case None =>
          DeferredLogExecutor.schedule(
            new Runnable {
              override def run(): Unit = attemptEmit()
            },
            SqlContextRetryDelayMillis,
            TimeUnit.MILLISECONDS
          )
      }
    }

    DeferredLogExecutor.execute(new Runnable {
      override def run(): Unit = attemptEmit()
    })
  }

  private def emitLog(
      logger: Logger,
      severity: Severity,
      severityText: String,
      body: String,
      attrs: Attributes,
      timestamp: Instant,
      context: Option[Context]
  ): Unit = {
    val logBuilder = logger
      .logRecordBuilder()
      .setSeverity(severity)
      .setSeverityText(severityText)
      .setBody(body)
      .setTimestamp(timestamp)
      .setAllAttributes(attrs)
    context.foreach(logBuilder.setContext)
    logBuilder.emit()
  }

  private def currentSessionTags(qe: QueryExecution): Set[String] =
    try {
      val session = Option(qe).map(_.sparkSession).orNull
      if (session == null) return Set.empty
      val maybeGetTags = session.getClass.getMethods.find(m => m.getName == "getTags" && m.getParameterCount == 0)
      maybeGetTags.flatMap { method =>
        method.invoke(session) match {
          case tags: java.util.Set[_] =>
            Some(tags.asScala.collect { case tag: String => tag }.toSet)
          case tags: scala.collection.Set[_] =>
            Some(tags.collect { case tag: String => tag }.toSet)
          case _ =>
            None
        }
      }.getOrElse(Set.empty)
    } catch {
      case _: Exception | _: LinkageError => Set.empty
    }

  private def currentLocalPropertyTraceContext(qe: QueryExecution): Option[Context] =
    try {
      val sc = Option(qe).map(_.sparkSession).map(_.sparkContext).orNull
      if (sc == null) return None

      Option(sc.getLocalProperty(TraceparentKey))
        .filter(_.nonEmpty)
        .flatMap(parseTraceparent)
        .orElse {
          Option(sc.getLocalProperty(JobTagsKey))
            .filter(_.nonEmpty)
            .map(_.split(",").iterator.map(_.trim).filter(_.nonEmpty).toSet)
            .flatMap(extractTraceparent)
        }
    } catch {
      case _: Exception | _: LinkageError => None
    }

  private def currentLocalPropertyRunContext(qe: QueryExecution): Option[DatabricksRunContext] =
    try {
      val sc = Option(qe).map(_.sparkSession).map(_.sparkContext).orNull
      if (sc == null) return None

      DatabricksRunContext.fromStrings(
        sc.getLocalProperty(DatabricksRunContext.JobRunIdKey),
        sc.getLocalProperty(DatabricksRunContext.TaskRunIdKey)
      ).orElse {
        Option(sc.getLocalProperty(JobTagsKey))
          .filter(_.nonEmpty)
          .map(_.split(",").iterator.map(_.trim).filter(_.nonEmpty).toSet)
          .flatMap(DatabricksRunContext.extractFromTags)
      }
    } catch {
      case _: Exception | _: LinkageError => None
    }

  private def extractTraceparent(jobTags: Set[String]): Option[Context] = {
    if (jobTags == null || jobTags.isEmpty) return None
    jobTags
      .collectFirst {
        case tag if tag.contains("traceparent:") =>
          tag.substring(tag.indexOf("traceparent:") + "traceparent:".length)
      }
      .flatMap(parseTraceparent)
  }

  private def parseTraceparent(traceparent: String): Option[Context] = {
    val parts = traceparent.split("-")
    if (parts.length != 4 || parts(0) != "00") return None
    val traceId = parts(1)
    val spanId = parts(2)
    val flags = parts(3)
    if (traceId.length != 32 || spanId.length != 16 || flags.length != 2) return None
    try {
      val spanContext = SpanContext.createFromRemoteParent(
        traceId,
        spanId,
        TraceFlags.fromByte(Integer.parseInt(flags, 16).toByte),
        TraceState.getDefault
      )
      if (!spanContext.isValid) return None
      Some(Context.root().`with`(Span.wrap(spanContext)))
    } catch {
      case _: Exception => None
    }
  }
}
