package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.trace.TraceContextCache
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.logs.{Logger, Severity}
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.{Filter, LogEvent}

import java.time.Instant

/**
 * Log4j2 appender that forwards WARN+ log events as OTel log records.
 *
 * Captures all Spark framework warnings and errors (executor OOMs, shuffle
 * failures, GC pressure, AQE re-optimizations, etc.) and emits them
 * through the OTel SDK's LoggerProvider — ending up in the same OTLP
 * endpoint and UC table as task/SQL/streaming logs.
 *
 * The appender obtains the OTel Logger from [[OtelHolder]], so it starts
 * emitting as soon as [[OtelEventProcessor.onApplicationStart]] runs.
 * Events before that are silently dropped (same pattern as the
 * StreamingQueryListener).
 *
 * Install programmatically via [[OtelLog4jAppender.install()]] or
 * via [[OtelLogPlugin]] (SparkPlugin for driver + executor).
 */
class OtelLog4jAppender private (
    name: String,
    filter: Filter,
    private val minLevel: Level
) extends AbstractAppender(name, filter, null, true, Property.EMPTY_ARRAY) {

  private val SuppressedLoggerPrefixes = Seq(
    "com.databrickslabs.otel.",
    "io.opentelemetry."
  )

  @volatile private var otelLogger: Logger = _

  /** Explicitly set the OTel Logger (used by executor plugins that can't use OtelHolder). */
  def setLogger(logger: Logger): Unit = otelLogger = logger

  override def append(event: LogEvent): Unit = {
    if (event.getLevel.intLevel() > minLevel.intLevel()) return
    if (shouldSuppress(event.getLoggerName)) return

    // Prefer explicitly set logger, then lazy-resolve from OtelHolder
    var logger = otelLogger
    if (logger == null) {
      OtelHolder.get() match {
        case Some(c) =>
          otelLogger = c.logger
          logger = c.logger
        case None => return
      }
    }

    val severity = mapSeverity(event.getLevel)
    val message = if (event.getMessage != null) event.getMessage.getFormattedMessage else ""

    val attrsBuilder = Attributes.builder()
      .put("log.logger", event.getLoggerName)
      .put("log.level", event.getLevel.name())

    if (event.getThreadName != null) {
      attrsBuilder.put("thread.name", event.getThreadName)
    }

    // Capture exception info
    val thrown = event.getThrown
    if (thrown != null) {
      attrsBuilder.put("exception.type", thrown.getClass.getName)
      if (thrown.getMessage != null) {
        attrsBuilder.put("exception.message", thrown.getMessage)
      }
      val sw = new java.io.StringWriter()
      thrown.printStackTrace(new java.io.PrintWriter(sw))
      val stacktrace = sw.toString
      attrsBuilder.put("exception.stacktrace", stacktrace.take(8192))
    }

    val timestamp = if (event.getInstant != null) {
      Instant.ofEpochMilli(event.getInstant.getEpochMillisecond)
    } else {
      Instant.now()
    }

    // Add task context attributes when running on an executor task thread.
    // Wrapped in try/catch for NoClassDefFoundError to handle Spark Connect
    // environments where TaskContext may not be on the classpath.
    val logBuilder = logger.logRecordBuilder()
      .setSeverity(severity)
      .setSeverityText(event.getLevel.name())
      .setBody(message)
      .setTimestamp(timestamp)
      .setAllAttributes(attrsBuilder.build())

    try {
      val tc = org.apache.spark.TaskContext.get()
      if (tc != null) {
        logBuilder.setAttribute(
          io.opentelemetry.api.common.AttributeKey.longKey("spark.stage.id"),
          tc.stageId().toLong: java.lang.Long)
        logBuilder.setAttribute(
          io.opentelemetry.api.common.AttributeKey.longKey("spark.stage.attempt.id"),
          tc.stageAttemptNumber().toLong: java.lang.Long)
        logBuilder.setAttribute(
          io.opentelemetry.api.common.AttributeKey.longKey("spark.task.attempt.id"),
          tc.taskAttemptId(): java.lang.Long)
        logBuilder.setAttribute(
          io.opentelemetry.api.common.AttributeKey.longKey("spark.partition.id"),
          tc.partitionId().toLong: java.lang.Long)

        // Correlate with driver-side stage span via cached RPC lookup
        TraceContextCache.getContextNonBlocking(tc.stageId(), tc.stageAttemptNumber()).foreach { traceCtx =>
          logBuilder.setContext(traceCtx)
        }
      }
    } catch {
      case _: NoClassDefFoundError => // TaskContext not on classpath (Spark Connect client)
    }

    logBuilder.emit()
  }

  private def shouldSuppress(loggerName: String): Boolean =
    Option(loggerName).exists(name => SuppressedLoggerPrefixes.exists(name.startsWith))

  private def mapSeverity(level: Level): Severity = level match {
    case Level.FATAL => Severity.FATAL
    case Level.ERROR => Severity.ERROR
    case Level.WARN  => Severity.WARN
    case Level.INFO  => Severity.INFO
    case Level.DEBUG => Severity.DEBUG
    case Level.TRACE => Severity.TRACE
    case _           => Severity.UNDEFINED_SEVERITY_NUMBER
  }
}

object OtelLog4jAppender extends org.apache.spark.internal.Logging {

  /**
   * Install the appender on the root Log4j2 logger.
   *
   * @param minLevel minimum level to forward (default WARN)
   */
  private val counter = new java.util.concurrent.atomic.AtomicInteger(0)

  def install(minLevel: Level = Level.WARN): OtelLog4jAppender = {
    val appender = new OtelLog4jAppender(s"OtelLog4jAppender-${counter.incrementAndGet()}", null, minLevel)
    appender.start()

    val ctx = org.apache.logging.log4j.LogManager.getContext(false)
      .asInstanceOf[org.apache.logging.log4j.core.LoggerContext]
    val rootConfig = ctx.getConfiguration.getRootLogger
    rootConfig.addAppender(appender, minLevel, null)
    ctx.updateLoggers()

    logInfo(s"Installed on root logger (minLevel=$minLevel)")
    appender
  }

  /** Remove the appender from the root logger. */
  def remove(appender: OtelLog4jAppender): Unit = {
    val ctx = org.apache.logging.log4j.LogManager.getContext(false)
      .asInstanceOf[org.apache.logging.log4j.core.LoggerContext]
    val rootConfig = ctx.getConfiguration.getRootLogger
    rootConfig.removeAppender(appender.getName)
    ctx.updateLoggers()
    appender.stop()
  }
}
