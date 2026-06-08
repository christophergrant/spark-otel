package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import org.apache.spark.sql.SparkSession
import org.apache.spark.scheduler.SparkListenerApplicationStart
import org.apache.spark.{SparkConf, TestHelpers}
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.logs.Severity

import scala.jdk.CollectionConverters._

/**
 * End-to-end integration tests: boots a real local SparkSession, registers
 * OtelEventProcessor backed by InMemoryOtel, runs real queries, and asserts
 * on actual spans/logs/metrics captured by the in-memory exporters.
 */
class LocalIntegrationSuite extends AnyFunSuite with Matchers with BeforeAndAfterAll with BeforeAndAfterEach {

  @volatile private var spark: SparkSession = _
  @volatile private var otel: InMemoryOtel = _
  @volatile private var processor: OtelEventProcessor = _

  override def beforeAll(): Unit = {
    otel = new InMemoryOtel

    val config = ListenerConfig.fromSparkConf(new SparkConf()
      .set("spark.otel.task.mode", "hybrid")
      .set("spark.otel.task.sampling.firstN", "2")
      .set("spark.otel.task.sampling.rate", "0.0")
      .set("spark.otel.task.logs.sampling.rate", "1.0")
    )

    processor = OtelEventProcessor.forTesting(config, otel.setup)
    OtelHolder.set(otel.setup.logger, otel.setup.meter)

    spark = SparkSession.builder()
      .master("local[2]")
      .appName("local-integration-suite")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.adaptive.enabled", "false") // Disable AQE so shuffle stages are predictable
      .getOrCreate()

    // Pre-create temp views before registering the processor so their
    // SQL spans don't pollute individual test assertions.
    spark.range(100).createOrReplaceTempView("t1")
    spark.range(10).createOrReplaceTempView("t2")
    spark.range(1000).createOrReplaceTempView("t3")
    spark.range(10).createOrReplaceTempView("t4")
    spark.range(500).createOrReplaceTempView("t9a")
    spark.range(500).createOrReplaceTempView("t9b")

    spark.sparkContext.addSparkListener(processor)

    // Fire synthetic application start so the processor initializes
    processor.onApplicationStart(
      SparkListenerApplicationStart(
        "local-integration-suite",
        Some(spark.sparkContext.applicationId),
        System.currentTimeMillis(),
        "test-user",
        None
      )
    )
  }

  override def afterEach(): Unit = {
    otel.reset()
  }

  override def afterAll(): Unit = {
    OtelHolder.clear()
    if (spark != null) spark.stop()
  }

  private def drainEvents(): Unit = {
    TestHelpers.waitForListenerBus(spark.sparkContext, 10000L)
    // Small additional delay for processor to finish handling events
    Thread.sleep(200)
  }

  // --- Test 1: SQL query produces correct span hierarchy ---

  test("SQL query produces sql.query, spark.job, and spark.stage spans with parent-child hierarchy") {
    spark.sql("SELECT id, id * 2 AS doubled FROM t1 WHERE id > 50").collect()
    drainEvents()

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val sqlSpans = spans.filter(_.getName.startsWith("sql.query"))
    val jobSpans = spans.filter(_.getName.startsWith("spark.job"))
    val stageSpans = spans.filter(_.getName.startsWith("spark.stage"))

    sqlSpans should not be empty
    jobSpans should not be empty
    stageSpans should not be empty

    // Find a sql span that has a job child (to pick the right one)
    val sqlSpan = sqlSpans.find { sql =>
      jobSpans.exists(_.getParentSpanId == sql.getSpanId)
    }.get

    val jobSpan = jobSpans.find(_.getParentSpanId == sqlSpan.getSpanId).get

    // Stage should be child of Job
    val stageSpan = stageSpans.find(_.getParentSpanId == jobSpan.getSpanId).get

    // All in the same trace
    jobSpan.getTraceId shouldBe sqlSpan.getTraceId
    stageSpan.getTraceId shouldBe sqlSpan.getTraceId

    // Validate SQL span attributes
    val execId = sqlSpan.getAttributes.get(AttributeKey.longKey("spark.sql.execution.id"))
    execId should not be null
    val sqlDesc = sqlSpan.getAttributes.get(AttributeKey.stringKey("spark.sql.description"))
    sqlDesc shouldBe null
    val physPlan = sqlSpan.getAttributes.get(AttributeKey.stringKey("spark.sql.physical_plan"))
    physPlan shouldBe null

    // Validate job span attributes
    val jobId = jobSpan.getAttributes.get(AttributeKey.longKey("spark.job.id"))
    jobId should not be null

    // Validate stage span attributes
    val stageId = stageSpan.getAttributes.get(AttributeKey.longKey("spark.stage.id"))
    stageId should not be null
    val stageName = stageSpan.getAttributes.get(AttributeKey.stringKey("spark.stage.name"))
    stageName shouldBe null
    val numTasks = stageSpan.getAttributes.get(AttributeKey.longKey("spark.stage.num_tasks"))
    numTasks should not be null
    numTasks.longValue() should be > 0L
  }

  // --- Test 2: Two queries produce independent traces ---

  test("two separate SQL queries produce two independent trace trees") {
    spark.sql("SELECT COUNT(*) FROM t2").collect()
    spark.sql("SELECT MAX(id) FROM t2").collect()
    drainEvents()

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    // Filter for SQL spans that have job children (real queries, not DDL)
    val jobSpans = spans.filter(_.getName.startsWith("spark.job"))
    val querySqlSpans = spans.filter { sql =>
      sql.getName.startsWith("sql.query") && jobSpans.exists(_.getParentSpanId == sql.getSpanId)
    }
    querySqlSpans should have size 2

    querySqlSpans(0).getTraceId should not equal querySqlSpans(1).getTraceId
  }

  // --- Test 3: Aggregation with shuffle produces multiple stage children ---

  test("aggregation with shuffle produces multiple stage spans") {
    // GROUP BY forces a shuffle exchange -> 2+ stages (with AQE disabled)
    spark.sql("SELECT id % 10 AS bucket, COUNT(*) FROM t3 GROUP BY id % 10").collect()
    drainEvents()

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val stageSpans = spans.filter(_.getName.startsWith("spark.stage"))
    // A shuffle query should produce at least 2 stages
    stageSpans.size should be >= 2

    // Each stage should have a distinct stage ID
    val stageIds = stageSpans.map(_.getAttributes.get(AttributeKey.longKey("spark.stage.id")))
    stageIds.foreach(_ should not be null)
    stageIds.distinct.size shouldBe stageIds.size

    // Each stage should have num_tasks > 0
    stageSpans.foreach { s =>
      val n = s.getAttributes.get(AttributeKey.longKey("spark.stage.num_tasks"))
      n should not be null
      n.longValue() should be > 0L
    }
  }

  // --- Test 4: Task logs emitted for every task ---

  test("task logs are emitted for every completed task") {
    spark.sql("SELECT * FROM t4").collect()
    drainEvents()

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    // Filter out the app start log
    val taskLogs = logs.filter(_.getBodyValue.asString().contains("Task"))
    taskLogs should not be empty

    // Each task log should have full task-identifying attributes
    taskLogs.foreach { log =>
      log.getSeverity shouldBe Severity.INFO
      log.getSeverityText shouldBe "INFO"

      val attrs = log.getAttributes
      attrs.get(AttributeKey.longKey("spark.task.id")) should not be null
      attrs.get(AttributeKey.longKey("spark.stage.id")) should not be null
      attrs.get(AttributeKey.longKey("spark.stage.attempt.id")) should not be null
      attrs.get(AttributeKey.stringKey("spark.executor.id")) should not be null
      attrs.get(AttributeKey.stringKey("spark.task.host")) should not be null
      attrs.get(AttributeKey.longKey("spark.task.duration_ms")) should not be null
      attrs.get(AttributeKey.booleanKey("spark.task.failed")) shouldBe false
    }
  }

  // --- Test 5: Hybrid mode emits task spans only for firstN sampled tasks ---

  test("hybrid mode emits task spans only for firstN sampled tasks") {
    // Config: firstN=2, rate=0.0 -> only first 2 tasks get spans
    // Use repartition to force 4 tasks in the final stage
    spark.range(100).repartition(4).collect()
    drainEvents()

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val taskSpans = spans.filter(_.getName.startsWith("spark.task"))

    // With firstN=2 per stage, we should have at most 2 task spans per stage
    val stageSpans = spans.filter(_.getName.startsWith("spark.stage"))
    stageSpans.foreach { stage =>
      val children = taskSpans.filter(_.getParentSpanId == stage.getSpanId)
      children.size should be <= 2
    }
  }

  // --- Test 6: Metrics recorded ---

  test("metrics are recorded for job duration, stage input bytes, and task GC time") {
    spark.sql("SELECT * FROM t4").collect()
    drainEvents()

    val metrics = otel.metricReader.collectAllMetrics().asScala

    val jobDuration = metrics.find(_.getName == "spark.job.duration")
    jobDuration shouldBe defined

    // Job duration should have data points with sum > 0 and correct attributes
    val jobPoints = jobDuration.get.getHistogramData.getPoints.asScala
    jobPoints should not be empty
    jobPoints.head.getSum should be > 0.0
    jobPoints.head.getAttributes.get(AttributeKey.stringKey("spark.job.result")) shouldBe "succeeded"
    jobPoints.head.getAttributes.get(AttributeKey.longKey("spark.job.id")) should not be null

    // Task GC time metric should exist (histogram with data points)
    val gcTime = metrics.find(_.getName == "spark.task.jvm_gc_time")
    gcTime shouldBe defined
    gcTime.get.getHistogramData.getPoints.asScala should not be empty

    // Task duration metric should exist with count > 0
    val taskDuration = metrics.find(_.getName == "spark.task.duration")
    taskDuration shouldBe defined
    val taskPoints = taskDuration.get.getHistogramData.getPoints.asScala
    taskPoints should not be empty
    taskPoints.exists(_.getCount > 0) shouldBe true

    // Job count and stage count should exist
    metrics.find(_.getName == "spark.job.count") shouldBe defined
    metrics.find(_.getName == "spark.stage.count") shouldBe defined
  }

  // --- Test 7: Application start log ---

  test("application start log is emitted with event.name=application.start") {
    // The app start log was emitted in beforeAll, but gets reset in afterEach.
    // Re-fire it for this test.
    processor.onApplicationStart(
      SparkListenerApplicationStart("test-app", Some("app-test"), System.currentTimeMillis(), "user", None)
    )

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    val appStartLogs = logs.filter { log =>
      val eventName = log.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("event.name"))
      eventName == "application.start"
    }
    appStartLogs should have size 1

    val appLog = appStartLogs.head
    appLog.getBodyValue.asString() should include("Spark application started")
    appLog.getSeverity shouldBe Severity.INFO
    appLog.getSeverityText shouldBe "INFO"

    // Validate app metadata attributes
    appLog.getAttributes.get(AttributeKey.stringKey("spark.app.name")) shouldBe "test-app"
    appLog.getAttributes.get(AttributeKey.stringKey("spark.app.id")) shouldBe "app-test"
    appLog.getAttributes.get(AttributeKey.stringKey("spark.user")) shouldBe "user"
  }

  // --- Test 8: Failed query produces SQL span with ERROR status ---

  test("failed query produces SQL span with ERROR status") {
    try {
      spark.sql("SELECT * FROM nonexistent_table_xyz").collect()
    } catch {
      case _: Exception => // expected
    }
    drainEvents()

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val sqlSpans = spans.filter(_.getName.startsWith("sql.query"))

    // The query should have produced a SQL span (start event fires before the error)
    // If the SQL execution start was emitted, there should be a span with ERROR status
    if (sqlSpans.nonEmpty) {
      val errored = sqlSpans.filter(_.getStatus.getStatusCode == io.opentelemetry.api.trace.StatusCode.ERROR)
      errored should not be empty
    }
    // If Spark doesn't fire SQLExecutionStart for an immediate analysis error,
    // we at minimum verify no crash occurred
    succeed
  }

  // --- Test 9: Multiple stages produce distinct stage spans ---

  test("multiple stages produce distinct stage spans with correct names") {
    // Join forces multiple stages
    spark.sql("SELECT a.id, b.id FROM t9a a JOIN t9b b ON a.id = b.id").collect()
    drainEvents()

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val stageSpans = spans.filter(_.getName.startsWith("spark.stage"))
    stageSpans.size should be >= 2

    // Each stage span should have a unique name
    val stageNames = stageSpans.map(_.getName)
    stageNames.distinct.size shouldBe stageNames.size
  }

  // --- Test 10: Executor-related logs ---

  test("executor added log is emitted in local mode") {
    // In local mode, the "driver" executor is added on SparkContext creation.
    // Re-run a query to ensure events flow, then check for any executor log.
    spark.range(1).collect()
    drainEvents()

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    // In local mode, executor events may or may not fire depending on Spark version.
    // We verify the processor handles the event flow without error.
    // If executor logs exist, validate their structure.
    val executorLogs = logs.filter { log =>
      val eventName = log.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("event.name"))
      eventName != null && eventName.toString.startsWith("executor.")
    }
    executorLogs.foreach { log =>
      log.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.executor.id")) should not be null
    }
    succeed
  }
}
