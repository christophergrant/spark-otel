package com.databrickslabs.otel.spark

import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.spark.sql.SparkSession
import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import java.util.concurrent.CopyOnWriteArrayList
import scala.jdk.CollectionConverters._

/**
 * Manual local OSS smoke test against a real OTLP endpoint.
 *
 * Run with:
 *   SPARK_OTEL_RUN_LOCAL_OTLP_SMOKE=1 OTEL_ENDPOINT=http://127.0.0.1:4318 sbt "testOnly com.databrickslabs.otel.spark.LocalOssOtlpSmokeSuite"
 */
object ManualOtlpTag extends Tag("com.databrickslabs.otel.spark.tags.ManualOtlp")

class LocalOssOtlpSmokeSuite extends AnyFunSuite with Matchers {

  private val endpoint = sys.env.getOrElse("OTEL_ENDPOINT", "")
  private val serviceName = "spark-otel-local-oss-smoke"
  private lazy val smokeResult = runSmoke()

  private case class SmokeResult(
      queryTotal: Long,
      taskCount: Long,
      naturalLogs: Seq[String],
      eventLogFiles: Seq[Path],
      driverLogMarker: String,
      executorLogMarker: String)

  private class CapturingAppender(name: String)
      extends AbstractAppender(name, null, null, true, Property.EMPTY_ARRAY) {
    val messages = new CopyOnWriteArrayList[String]()

    override def append(event: LogEvent): Unit = {
      if (event.getMessage != null) messages.add(event.getMessage.getFormattedMessage)
    }
  }

  test("Spark query behavior remains normal with JVM OTel setup enabled", ManualOtlpTag) {
    smokeResult.queryTotal shouldBe 4950L
    smokeResult.taskCount shouldBe 32L
  }

  test("natural driver and executor Log4j logs still reach existing appenders", ManualOtlpTag) {
    smokeResult.naturalLogs should contain(smokeResult.driverLogMarker)
    smokeResult.naturalLogs should contain(smokeResult.executorLogMarker)
  }

  test("Spark event log is still emitted", ManualOtlpTag) {
    smokeResult.eventLogFiles should not be empty
    smokeResult.eventLogFiles.exists(path => Files.size(path) > 0L) shouldBe true
  }

  private def runSmoke(): SmokeResult = {
    assume(endpoint.nonEmpty, "Set OTEL_ENDPOINT to run the local OSS OTLP smoke suite")

    val driverLogMarker = s"spark-otel-local-driver-log-${System.nanoTime()}"
    val executorLogMarker = s"spark-otel-local-executor-log-${System.nanoTime()}"
    val eventLogDir = Files.createTempDirectory("spark-otel-local-oss-event-log-")
    val captureAppender = new CapturingAppender(s"spark-otel-local-natural-log-capture-${System.nanoTime()}")
    captureAppender.start()
    addCaptureAppender(captureAppender)

    try {
      val spark = SparkSession.builder()
        .master("local[2]")
        .appName(serviceName)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", eventLogDir.toUri.toString)
        .config("spark.extraListeners", "com.databrickslabs.otel.spark.OtelSparkListener")
        .config("spark.sql.queryExecutionListeners", "com.databrickslabs.otel.spark.OtelQueryExecutionListener")
        .config("spark.plugins", "com.databrickslabs.otel.spark.OtelLogPlugin")
        .config("spark.otel.exporter.otlp.endpoint", endpoint)
        .config("spark.otel.exporter.otlp.protocol", "http/protobuf")
        .config("spark.otel.service.name", serviceName)
        .config("spark.otel.connection.validate", "true")
        .config("spark.otel.traces.enabled", "true")
        .config("spark.otel.logs.enabled", "true")
        .config("spark.otel.metrics.enabled", "true")
        .config("spark.otel.task.mode", "logs")
        .config("spark.otel.task.logs.sampling.rate", "1.0")
        .config("spark.otel.log.forwarding.enabled", "true")
        .config("spark.otel.log.level", "ERROR")
        .config("spark.otel.bsp.schedule.delay", "200")
        .config("spark.otel.bsp.export.timeout", "5000")
        .config("spark.otel.exporter.otlp.timeout", "5000")
        .config("spark.otel.metric.reader.interval", "500")
        .getOrCreate()

      val counts = try {
        import spark.implicits._

        spark.range(100).toDF("id").createOrReplaceTempView("local_oss")
        val queryTotal = spark.sql("SELECT SUM(id) AS total FROM local_oss").collect().head.getLong(0)

        LogManager.getLogger("spark.otel.local.driver").error(driverLogMarker)
        val marker = executorLogMarker
        val taskCount = spark.sparkContext.parallelize(1 to 32, 4).mapPartitions { it =>
          LogManager.getLogger("spark.otel.local.executor").error(marker)
          it
        }.count()
        (queryTotal, taskCount)
      } finally {
        spark.stop()
      }

      Thread.sleep(2000)
      SmokeResult(
        queryTotal = counts._1,
        taskCount = counts._2,
        naturalLogs = captureAppender.messages.asScala.toSeq,
        eventLogFiles = listEventLogFiles(eventLogDir),
        driverLogMarker = driverLogMarker,
        executorLogMarker = executorLogMarker)
    } finally {
      captureAppender.stop()
      removeCaptureAppender(captureAppender)
    }
  }

  private def addCaptureAppender(captureAppender: CapturingAppender): Unit = {
    val logCtx = LogManager.getContext(false).asInstanceOf[LoggerContext]
    logCtx.getConfiguration.getRootLogger.addAppender(captureAppender, Level.ERROR, null)
    logCtx.updateLoggers()
  }

  private def removeCaptureAppender(captureAppender: CapturingAppender): Unit = {
    val logCtx = LogManager.getContext(false).asInstanceOf[LoggerContext]
    logCtx.getConfiguration.getRootLogger.removeAppender(captureAppender.getName)
    logCtx.updateLoggers()
  }

  private def listEventLogFiles(eventLogDir: Path): Seq[Path] = {
    val stream = Files.walk(eventLogDir)
    try stream.iterator().asScala.filter(path => Files.isRegularFile(path)).toSeq
    finally stream.close()
  }
}
