package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.testutil.OtlpHttpCollector
import io.opentelemetry.proto.trace.v1.Status
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import java.util.concurrent.CopyOnWriteArrayList
import scala.jdk.CollectionConverters._

/**
 * True end-to-end test: boots Spark with spark.extraListeners pointing at a
 * local OTLP HTTP collector, runs real queries, then asserts on the decoded
 * protobuf wire-format data that would actually be shipped to a backend.
 *
 * This tests the full pipeline:
 *   Spark events → OtelSparkListener → OtelEventProcessor.create() →
 *   real OtelSetup (BatchSpanProcessor + OtlpHttpSpanExporter) →
 *   HTTP protobuf → OtlpHttpCollector → decoded proto assertions
 */
class OtelExportE2ESuite extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var collector: OtlpHttpCollector = _
  private var eventLogDir: Path = _
  private var captureAppender: CapturingAppender = _
  private var eventLogFiles: Seq[Path] = Seq.empty
  private val driverLogMarker = s"spark-otel-driver-natural-log-${System.nanoTime()}"
  private val executorLogMarker = s"spark-otel-executor-natural-log-${System.nanoTime()}"

  private class CapturingAppender(name: String)
      extends AbstractAppender(name, null, null, true, Property.EMPTY_ARRAY) {
    val messages = new CopyOnWriteArrayList[String]()

    override def append(event: LogEvent): Unit = {
      if (event.getMessage != null) messages.add(event.getMessage.getFormattedMessage)
    }
  }

  override def beforeAll(): Unit = {
    collector = new OtlpHttpCollector
    collector.start()
    eventLogDir = Files.createTempDirectory("spark-otel-event-log-")
    captureAppender = new CapturingAppender(s"spark-otel-natural-log-capture-${System.nanoTime()}")
    captureAppender.start()
    val logCtx = LogManager.getContext(false).asInstanceOf[LoggerContext]
    logCtx.getConfiguration.getRootLogger.addAppender(captureAppender, Level.ERROR, null)
    logCtx.updateLoggers()

    val spark = SparkSession.builder()
      .master("local[2]")
      .appName("otel-export-e2e")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.eventLog.enabled", "true")
      .config("spark.eventLog.dir", eventLogDir.toUri.toString)
      .config("spark.extraListeners", "com.databrickslabs.otel.spark.OtelSparkListener")
      .config("spark.sql.queryExecutionListeners", "com.databrickslabs.otel.spark.OtelQueryExecutionListener")
      .config("spark.plugins", "com.databrickslabs.otel.spark.OtelLogPlugin")
      .config("spark.otel.exporter.otlp.endpoint", collector.endpoint)
      .config("spark.otel.task.mode", "hybrid")
      .config("spark.otel.task.sampling.firstN", "2")
      .config("spark.otel.task.sampling.rate", "0.0")
      .config("spark.otel.task.logs.sampling.rate", "1.0")
      .config("spark.otel.log.forwarding.enabled", "true")
      .config("spark.otel.log.level", "ERROR")
      // Speed up batch processing for tests
      .config("spark.otel.bsp.schedule.delay", "200")
      .config("spark.otel.bsp.export.timeout", "5000")
      .config("spark.otel.exporter.otlp.timeout", "5000")
      .config("spark.otel.metric.reader.interval", "1000")
      .getOrCreate()

    try {
      // Run queries to generate telemetry across all signals
      spark.range(100).createOrReplaceTempView("e2e")
      spark.sql("SELECT id, id * 2 AS doubled FROM e2e WHERE id > 50").collect()
      spark.sql("SELECT id % 5 AS bucket, COUNT(*) AS cnt FROM e2e GROUP BY id % 5").collect()
      LogManager.getLogger("spark.otel.e2e.driver").error(driverLogMarker)
      val marker = executorLogMarker
      spark.sparkContext.parallelize(Seq(1, 2), 2).foreachPartition { _ =>
        LogManager.getLogger("spark.otel.e2e.executor").error(marker)
      }
    } finally {
      // stop() triggers onApplicationEnd → forceFlush(), plus the shutdown hook
      spark.stop()
      eventLogFiles = listEventLogFiles()
      // Allow time for HTTP requests to arrive
      Thread.sleep(3000)
    }
  }

  override def afterAll(): Unit = {
    if (captureAppender != null) {
      val logCtx = LogManager.getContext(false).asInstanceOf[LoggerContext]
      logCtx.getConfiguration.getRootLogger.removeAppender(captureAppender.getName)
      logCtx.updateLoggers()
      captureAppender.stop()
    }
    if (collector != null) collector.stop()
  }

  private def listEventLogFiles(): Seq[Path] = {
    val stream = Files.walk(eventLogDir)
    try stream.iterator().asScala.filter(path => Files.isRegularFile(path)).toSeq
    finally stream.close()
  }

  // --- Traces ---

  test("OTLP traces endpoint received export requests") {
    collector.allSpans should not be empty
  }

  test("exported spans include sql.query, spark.job, and spark.stage") {
    val spans = collector.allSpans
    val names = spans.map(_.getName)

    names.exists(_.startsWith("sql.query")) shouldBe true
    names.exists(_.startsWith("spark.job")) shouldBe true
    names.exists(_.startsWith("spark.stage")) shouldBe true
  }

  test("SQL span has correct wire-format attributes") {
    val sqlSpans = collector.allSpans.filter(_.getName.startsWith("sql.query"))
    sqlSpans should not be empty

    val span = sqlSpans.last
    collector.getLongAttr(span, "spark.sql.execution.id") shouldBe defined
    collector.getStringAttr(span, "spark.sql.description") shouldBe empty
    collector.getStringAttr(span, "spark.sql.physical_plan") shouldBe empty
  }

  test("job span has spark.job.id attribute in wire format") {
    val jobSpans = collector.allSpans.filter(_.getName.startsWith("spark.job"))
    jobSpans should not be empty

    val span = jobSpans.head
    collector.getLongAttr(span, "spark.job.id") shouldBe defined
  }

  test("stage span has correct wire-format attributes") {
    val stageSpans = collector.allSpans.filter(_.getName.startsWith("spark.stage"))
    stageSpans should not be empty

    val span = stageSpans.head
    collector.getLongAttr(span, "spark.stage.id") shouldBe defined
    collector.getLongAttr(span, "spark.stage.attempt.id") shouldBe defined
    collector.getStringAttr(span, "spark.stage.name") shouldBe empty
    collector.getLongAttr(span, "spark.stage.num_tasks") shouldBe defined
    collector.getLongAttr(span, "spark.stage.num_tasks").get should be > 0L
  }

  test("span parent-child hierarchy is correct in wire format") {
    val spans = collector.allSpans
    val spanMap = spans.map(s => collector.spanIdHex(s) -> s).toMap

    val jobSpans = spans.filter(_.getName.startsWith("spark.job"))
    val stageSpans = spans.filter(_.getName.startsWith("spark.stage"))
    val sqlSpans = spans.filter(_.getName.startsWith("sql.query"))

    // At least one job should parent to a SQL span
    val jobWithSqlParent = jobSpans.exists { job =>
      val parentId = collector.parentSpanIdHex(job)
      sqlSpans.exists(sql => collector.spanIdHex(sql) == parentId)
    }
    jobWithSqlParent shouldBe true

    // At least one stage should parent to a job span
    val stageWithJobParent = stageSpans.exists { stage =>
      val parentId = collector.parentSpanIdHex(stage)
      jobSpans.exists(job => collector.spanIdHex(job) == parentId)
    }
    stageWithJobParent shouldBe true

    // Verify trace ID consistency: child shares parent's trace ID
    jobSpans.foreach { job =>
      val parentId = collector.parentSpanIdHex(job)
      val parent = spanMap.get(parentId)
      parent.foreach { p =>
        collector.traceIdHex(job) shouldBe collector.traceIdHex(p)
      }
    }
  }

  test("two queries produce distinct trace IDs in wire format") {
    val sqlSpans = collector.allSpans.filter(_.getName.startsWith("sql.query"))
    val jobSpans = collector.allSpans.filter(_.getName.startsWith("spark.job"))

    // Find SQL spans that actually have job children (real queries, not DDL)
    val querySqlSpans = sqlSpans.filter { sql =>
      val sqlId = collector.spanIdHex(sql)
      jobSpans.exists(j => collector.parentSpanIdHex(j) == sqlId)
    }
    querySqlSpans.size should be >= 2

    val traceIds = querySqlSpans.map(collector.traceIdHex).distinct
    traceIds.size should be >= 2
  }

  // --- Logs ---

  test("OTLP logs endpoint received export requests") {
    collector.allLogs should not be empty
  }

  test("natural driver and executor Log4j logs still reach existing appenders") {
    val naturalLogs = captureAppender.messages.asScala
    naturalLogs should contain(driverLogMarker)
    naturalLogs should contain(executorLogMarker)
  }

  test("natural driver and executor Log4j logs are forwarded to OTLP") {
    val bodies = collector.allLogs.map(_.getBody.getStringValue)
    bodies should contain(driverLogMarker)
    bodies should contain(executorLogMarker)
  }

  test("Spark event log is still written when OTel setup is enabled") {
    eventLogFiles should not be empty
    eventLogFiles.exists(path => Files.size(path) > 0L) shouldBe true
  }

  test("application start log has correct wire-format attributes") {
    val appStartLogs = collector.allLogs.filter { log =>
      collector.getLogStringAttr(log, "event.name").contains("application.start")
    }
    appStartLogs should not be empty

    val log = appStartLogs.head
    log.getBody.getStringValue should include("application started")
    collector.getLogStringAttr(log, "spark.app.name") shouldBe Some("otel-export-e2e")
    collector.getLogStringAttr(log, "spark.app.id") shouldBe defined
    log.getSeverityText shouldBe "INFO"
  }

  test("task logs have task-identifying attributes in wire format") {
    val taskLogs = collector.allLogs.filter(_.getBody.getStringValue.contains("Task"))
    taskLogs should not be empty

    val log = taskLogs.head
    collector.getLogLongAttr(log, "spark.task.id") shouldBe defined
    collector.getLogLongAttr(log, "spark.stage.id") shouldBe defined
    collector.getLogStringAttr(log, "spark.executor.id") shouldBe defined
    collector.getLogStringAttr(log, "spark.task.host") shouldBe defined
    collector.getLogLongAttr(log, "spark.task.duration_ms") shouldBe defined
  }

  test("application end log is exported") {
    val appEndLogs = collector.allLogs.filter { log =>
      collector.getLogStringAttr(log, "event.name").contains("application.end")
    }
    appEndLogs should not be empty
    appEndLogs.head.getBody.getStringValue should include("application ended")
  }

  // --- Metrics ---

  test("OTLP metrics endpoint received export requests") {
    collector.allMetrics should not be empty
  }

  test("spark.job.duration metric is exported with correct structure") {
    val jobDuration = collector.allMetrics.find(_.getName == "spark.job.duration")
    jobDuration shouldBe defined

    val metric = jobDuration.get
    metric.getUnit shouldBe "ms"
    metric.getDescription should include("Duration")

    // It's a histogram
    metric.hasHistogram shouldBe true
    val points = metric.getHistogram.getDataPointsList.asScala
    points should not be empty

    // Duration should be > 0
    points.exists(_.getSum > 0.0) shouldBe true
  }

  test("spark.task.jvm_gc_time metric is exported") {
    val gcTime = collector.allMetrics.find(_.getName == "spark.task.jvm_gc_time")
    gcTime shouldBe defined
    gcTime.get.hasHistogram shouldBe true
  }

  test("spark.job.count metric is exported") {
    val jobCount = collector.allMetrics.find(_.getName == "spark.job.count")
    jobCount shouldBe defined
    jobCount.get.hasSum shouldBe true
  }

  test("spark.stage.count metric is exported") {
    val stageCount = collector.allMetrics.find(_.getName == "spark.stage.count")
    stageCount shouldBe defined
  }

  test("spark.task.duration metric is exported") {
    val taskDuration = collector.allMetrics.find(_.getName == "spark.task.duration")
    taskDuration shouldBe defined
    taskDuration.get.hasHistogram shouldBe true

    val points = taskDuration.get.getHistogram.getDataPointsList.asScala
    points should not be empty
    // At least some tasks ran
    points.exists(_.getCount > 0) shouldBe true
  }

  // --- Resource attributes ---

  test("resource attributes include service.name and app metadata") {
    val attrs = collector.resourceAttributes
    attrs should not be empty

    attrs.get("service.name") shouldBe Some("spark")
    attrs.get("spark.app.name") shouldBe Some("otel-export-e2e")
    attrs.get("spark.app.id") shouldBe defined
  }
}
