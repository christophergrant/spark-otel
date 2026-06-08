package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.logs.Severity
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.impl.Log4jLogEvent
import org.apache.logging.log4j.message.SimpleMessage
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.{Filter, LogEvent, LoggerContext}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.CopyOnWriteArrayList
import scala.jdk.CollectionConverters._

class OtelLog4jAppenderSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private var otel: InMemoryOtel = _
  private var appender: OtelLog4jAppender = _

  private class CapturingAppender(name: String)
      extends AbstractAppender(name, null, null, true, Property.EMPTY_ARRAY) {
    val messages = new CopyOnWriteArrayList[String]()

    override def append(event: LogEvent): Unit = {
      if (event.getMessage != null) messages.add(event.getMessage.getFormattedMessage)
    }
  }

  override def beforeEach(): Unit = {
    otel = new InMemoryOtel
    OtelHolder.set(otel.setup.logger, otel.setup.meter)
    appender = OtelLog4jAppender.install(Level.WARN)
  }

  override def afterEach(): Unit = {
    OtelLog4jAppender.remove(appender)
    OtelHolder.clear()
  }

  private def makeEvent(level: Level, loggerName: String, message: String, thrown: Throwable = null): Log4jLogEvent = {
    Log4jLogEvent.newBuilder()
      .setLevel(level)
      .setLoggerName(loggerName)
      .setMessage(new SimpleMessage(message))
      .setThrown(thrown)
      .setThreadName(Thread.currentThread().getName)
      .build()
  }

  test("WARN log is captured as OTel log record") {
    appender.append(makeEvent(Level.WARN, "test.warn", "something is wrong"))

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val log = logs.head
    log.getSeverity shouldBe Severity.WARN
    log.getBodyValue.asString() shouldBe "something is wrong"
    log.getAttributes.get(AttributeKey.stringKey("log.logger")) shouldBe "test.warn"
    log.getAttributes.get(AttributeKey.stringKey("log.level")) shouldBe "WARN"
  }

  test("installing OTel appender preserves natural root log appenders") {
    val marker = s"spark-otel-natural-driver-log-${System.nanoTime()}"
    val capture = new CapturingAppender(s"natural-log-capture-${System.nanoTime()}")
    capture.start()

    val ctx = LogManager.getContext(false).asInstanceOf[LoggerContext]
    val rootConfig = ctx.getConfiguration.getRootLogger
    rootConfig.addAppender(capture, Level.ERROR, null)
    ctx.updateLoggers()

    try {
      LogManager.getLogger("spark.otel.local.driver").error(marker)

      capture.messages.asScala should contain(marker)
      otel.logExporter.getFinishedLogRecordItems.asScala
        .map(_.getBodyValue.asString()) should contain(marker)
    } finally {
      rootConfig.removeAppender(capture.getName)
      ctx.updateLoggers()
      capture.stop()
    }
  }

  test("ERROR log with exception captures exception attributes") {
    val ex = new RuntimeException("boom")
    appender.append(makeEvent(Level.ERROR, "test.error", "operation failed", ex))

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val log = logs.head
    log.getSeverity shouldBe Severity.ERROR
    log.getAttributes.get(AttributeKey.stringKey("exception.type")) shouldBe "java.lang.RuntimeException"
    log.getAttributes.get(AttributeKey.stringKey("exception.message")) shouldBe "boom"
    log.getAttributes.get(AttributeKey.stringKey("exception.stacktrace")) should include("RuntimeException")
  }

  test("INFO log is filtered out when minLevel is WARN") {
    appender.append(makeEvent(Level.INFO, "test.info", "just info"))

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs shouldBe empty
  }

  test("internal otel loggers are suppressed to avoid recursive forwarding") {
    appender.append(makeEvent(Level.ERROR, "com.databrickslabs.otel.spark.metrics.LoggingExporters", "internal exporter warning"))
    appender.append(makeEvent(Level.ERROR, "io.opentelemetry.exporter.otlp.logs", "otel sdk warning"))

    otel.logExporter.getFinishedLogRecordItems.asScala shouldBe empty
  }

  test("thread name is captured") {
    appender.append(makeEvent(Level.WARN, "test.thread", "thread test"))

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val threadName = logs.head.getAttributes.get(AttributeKey.stringKey("thread.name"))
    threadName shouldBe Thread.currentThread().getName
  }

  test("setLogger overrides OtelHolder resolution") {
    val separateOtel = new InMemoryOtel
    appender.setLogger(separateOtel.setup.logger)

    appender.append(makeEvent(Level.WARN, "test.explicit", "explicit logger test"))

    val logs = separateOtel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val originalLogs = otel.logExporter.getFinishedLogRecordItems.asScala
    originalLogs shouldBe empty
  }

  test("logs before OtelHolder is set are silently dropped") {
    OtelLog4jAppender.remove(appender)
    OtelHolder.clear()

    val freshAppender = OtelLog4jAppender.install(Level.WARN)
    freshAppender.append(makeEvent(Level.WARN, "test.early", "too early"))

    otel.logExporter.getFinishedLogRecordItems.asScala shouldBe empty

    OtelLog4jAppender.remove(freshAppender)
    // Re-install for afterEach
    OtelHolder.set(otel.setup.logger, otel.setup.meter)
    appender = OtelLog4jAppender.install(Level.WARN)
  }

  test("FATAL maps to FATAL severity") {
    appender.append(makeEvent(Level.FATAL, "test.fatal", "fatal error"))

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1
    logs.head.getSeverity shouldBe Severity.FATAL
  }
}
