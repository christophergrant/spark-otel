package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import com.databrickslabs.otel.spark.trace.TraceContextRegistry
import org.apache.spark.scheduler._
import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.apache.spark.{SparkConf, TestHelpers, Success => SparkSuccess, TaskEndReason}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.Properties
import java.util.concurrent.{CountDownLatch, ExecutorService, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.jdk.CollectionConverters._

class OtelSparkListenerSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private class CountingOtelSetup(delegate: OtelSetup) extends OtelSetup {
    val logFlushCount = new AtomicInteger(0)

    override def tracer = delegate.tracer
    override def meter = delegate.meter
    override def logger = delegate.logger
    override def debugMetrics = delegate.debugMetrics

    override def forceFlushLogs(): Unit = {
      logFlushCount.incrementAndGet()
      delegate.forceFlushLogs()
    }

    override def forceFlush(): Unit = delegate.forceFlush()
    override def shutdown(): Unit = delegate.shutdown()
  }

  private var otel: InMemoryOtel = _
  private var processor: OtelEventProcessor = _

  private def configFrom(conf: SparkConf): ListenerConfig = ListenerConfig.fromSparkConf(conf)

  override def beforeEach(): Unit = {
    OtelHolder.clear()
    TraceContextRegistry.clear()
    otel = new InMemoryOtel
    val conf = new SparkConf()
      .set("spark.otel.task.mode", "logs")
      .set("spark.otel.task.logs.sampling.rate", "1.0")
      .set("spark.otel.traces.enabled", "true")
      .set("spark.otel.metrics.enabled", "true")
      .set("spark.otel.logs.enabled", "true")
    processor = OtelEventProcessor.forTesting(configFrom(conf), otel.setup)
  }

  override def afterEach(): Unit = {
    OtelHolder.clear()
    TraceContextRegistry.clear()
  }

  test("full event sequence: SQL → Job → Stage → Task produces correct trace hierarchy") {
    processor.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None))

    processor.onOtherEvent(createSqlStart(executionId = 1L))

    val jobProps = new Properties()
    jobProps.setProperty("spark.sql.execution.id", "1")
    val stageInfo = createStageInfo(stageId = 0, attemptNumber = 0, numTasks = 2)
    processor.onJobStart(SparkListenerJobStart(jobId = 0, time = 2000L, stageInfos = Seq(stageInfo), properties = jobProps))

    processor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))

    processor.onTaskEnd(createTaskEnd(stageId = 0, stageAttemptId = 0, taskId = 0, failed = false))
    processor.onTaskEnd(createTaskEnd(stageId = 0, stageAttemptId = 0, taskId = 1, failed = false))

    stageInfo.completionTime = Some(3000L)
    processor.onStageCompleted(SparkListenerStageCompleted(stageInfo))

    processor.onJobEnd(SparkListenerJobEnd(jobId = 0, time = 3500L, JobSucceeded))

    processor.onOtherEvent(createSqlEnd(executionId = 1L))

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 3

    val sqlSpan = spans.find(_.getName == "sql.query 1").get
    val jobSpan = spans.find(_.getName == "spark.job 0").get
    val stageSpan = spans.find(_.getName == "spark.stage 0.0").get

    jobSpan.getParentSpanId shouldBe sqlSpan.getSpanId
    stageSpan.getParentSpanId shouldBe jobSpan.getSpanId

    // Verify logs (app start + 2 task logs)
    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 3

    val taskLogs = logs.filter(_.getBodyValue.asString().contains("Task"))
    taskLogs should have size 2
  }

  test("job without SQL context produces standalone root span") {
    processor.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None))

    val stageInfo = createStageInfo(0, 0, 2)
    processor.onJobStart(SparkListenerJobStart(0, 2000L, Seq(stageInfo), new Properties()))
    processor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))
    stageInfo.completionTime = Some(3000L)
    processor.onStageCompleted(SparkListenerStageCompleted(stageInfo))
    processor.onJobEnd(SparkListenerJobEnd(0, 3500L, JobSucceeded))

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 2

    val jobSpan = spans.find(_.getName == "spark.job 0").get
    jobSpan.getParentSpanId should (equal("0000000000000000") or have length 0)
  }

  test("application start log includes spark.user when available") {
    processor.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "alice", None))

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1
    val appLog = logs.head

    appLog.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("event.name")) shouldBe "application.start"
    appLog.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.user")) shouldBe "alice"
  }

  test("task scheduling diagnostics are omitted by default") {
    processor.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None))

    val stageInfo = createStageInfo(0, 0, 1)
    processor.onJobStart(SparkListenerJobStart(0, 2000L, Seq(stageInfo), new Properties()))
    processor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))
    processor.onTaskEnd(createTaskEnd(0, 0, 0, failed = true, speculative = true, killReason = "task decommissioned after preemption"))

    val taskLog = otel.logExporter.getFinishedLogRecordItems.asScala
      .find(_.getBodyValue.asString().contains("Task"))
      .get

    val attrs = taskLog.getAttributes
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.speculative")) shouldBe null
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.killed")) shouldBe null
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.preempted")) shouldBe null
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.task.preemption_reason")) shouldBe null
  }

  test("task scheduling diagnostics are included when enabled") {
    val conf = new SparkConf()
      .set("spark.otel.task.mode", "logs")
      .set("spark.otel.task.scheduling.diagnostics.enabled", "true")
    val diagOtel = new InMemoryOtel
    val diagProcessor = OtelEventProcessor.forTesting(configFrom(conf), diagOtel.setup)

    diagProcessor.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None))

    val stageInfo = createStageInfo(0, 0, 1)
    diagProcessor.onJobStart(SparkListenerJobStart(0, 2000L, Seq(stageInfo), new Properties()))
    diagProcessor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))
    diagProcessor.onTaskEnd(createTaskEnd(0, 0, 0, failed = true, speculative = true, killReason = "task decommissioned after preemption"))

    val taskLog = diagOtel.logExporter.getFinishedLogRecordItems.asScala
      .find(_.getBodyValue.asString().contains("Task"))
      .get

    val attrs = taskLog.getAttributes
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.speculative")) shouldBe true
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.killed")) shouldBe true
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.preempted")) shouldBe true
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.task.preemption_reason")) should include("preemption")
  }

  test("job end force-flushes task logs when sampled task logs are enabled") {
    val countingSetup = new CountingOtelSetup(new InMemoryOtel().setup)
    val flushProcessor = OtelEventProcessor.forTesting(configFrom(new SparkConf()
      .set("spark.otel.task.mode", "logs")
      .set("spark.otel.task.logs.sampling.rate", "1.0")), countingSetup)

    flushProcessor.onApplicationStart(SparkListenerApplicationStart("test", Some("app-1"), 1000L, "user", None))

    val stageInfo = createStageInfo(0, 0, 1)
    flushProcessor.onJobStart(SparkListenerJobStart(0, 2000L, Seq(stageInfo), new Properties()))
    flushProcessor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))
    flushProcessor.onTaskEnd(createTaskEnd(0, 0, 0, failed = false))
    flushProcessor.onJobEnd(SparkListenerJobEnd(0, 3500L, JobSucceeded))

    countingSetup.logFlushCount.get() shouldBe 1
  }

  test("job end does not force-flush task logs when task log sampling is disabled") {
    val countingSetup = new CountingOtelSetup(new InMemoryOtel().setup)
    val flushProcessor = OtelEventProcessor.forTesting(configFrom(new SparkConf()
      .set("spark.otel.task.mode", "logs")
      .set("spark.otel.task.logs.sampling.rate", "0.0")), countingSetup)

    flushProcessor.onApplicationStart(SparkListenerApplicationStart("test", Some("app-1"), 1000L, "user", None))

    val stageInfo = createStageInfo(0, 0, 1)
    flushProcessor.onJobStart(SparkListenerJobStart(0, 2000L, Seq(stageInfo), new Properties()))
    flushProcessor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))
    flushProcessor.onTaskEnd(createTaskEnd(0, 0, 0, failed = false))
    flushProcessor.onJobEnd(SparkListenerJobEnd(0, 3500L, JobSucceeded))

    countingSetup.logFlushCount.get() shouldBe 0
  }

  test("task span scheduling diagnostics are included when enabled") {
    val conf = new SparkConf()
      .set("spark.otel.task.mode", "full")
      .set("spark.otel.task.scheduling.diagnostics.enabled", "true")
    val diagOtel = new InMemoryOtel
    val diagProcessor = OtelEventProcessor.forTesting(configFrom(conf), diagOtel.setup)

    diagProcessor.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None))

    val stageInfo = createStageInfo(0, 0, 1)
    diagProcessor.onJobStart(SparkListenerJobStart(0, 2000L, Seq(stageInfo), new Properties()))
    diagProcessor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))
    diagProcessor.onTaskEnd(createTaskEnd(0, 0, 0, failed = true, speculative = true, killReason = "task decommissioned after preemption"))

    val taskSpan = diagOtel.spanExporter.getFinishedSpanItems.asScala
      .find(_.getName == "spark.task 0")
      .get

    val attrs = taskSpan.getAttributes
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.speculative")) shouldBe true
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.killed")) shouldBe true
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.preempted")) shouldBe true
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.task.preemption_reason")) should include("preemption")
  }

  test("hybrid mode emits task spans for failed tasks") {
    val conf = new SparkConf()
      .set("spark.otel.task.mode", "hybrid")
      .set("spark.otel.task.sampling.rate", "0.0")
      .set("spark.otel.task.sampling.firstN", "0")
    val hybridOtel = new InMemoryOtel
    val hybridProcessor = OtelEventProcessor.forTesting(configFrom(conf), hybridOtel.setup)

    hybridProcessor.onApplicationStart(SparkListenerApplicationStart("test", Some("app-1"), 1000L, "user", None))

    val stageInfo = createStageInfo(0, 0, 2)
    hybridProcessor.onJobStart(SparkListenerJobStart(0, 2000L, Seq(stageInfo), new Properties()))
    hybridProcessor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))

    hybridProcessor.onTaskEnd(createTaskEnd(0, 0, 0, failed = false))
    hybridProcessor.onTaskEnd(createTaskEnd(0, 0, 1, failed = true))

    val spans = hybridOtel.spanExporter.getFinishedSpanItems.asScala
    val taskSpans = spans.filter(_.getName.startsWith("spark.task"))
    taskSpans should have size 1
    taskSpans.head.getName shouldBe "spark.task 1"
  }

  test("full mode emits task spans for all tasks") {
    val conf = new SparkConf().set("spark.otel.task.mode", "full")
    val fullOtel = new InMemoryOtel
    val fullProcessor = OtelEventProcessor.forTesting(configFrom(conf), fullOtel.setup)

    fullProcessor.onApplicationStart(SparkListenerApplicationStart("test", Some("app-1"), 1000L, "user", None))

    val stageInfo = createStageInfo(0, 0, 2)
    fullProcessor.onJobStart(SparkListenerJobStart(0, 2000L, Seq(stageInfo), new Properties()))
    fullProcessor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))

    fullProcessor.onTaskEnd(createTaskEnd(0, 0, 0, failed = false))
    fullProcessor.onTaskEnd(createTaskEnd(0, 0, 1, failed = false))

    val spans = fullOtel.spanExporter.getFinishedSpanItems.asScala
    val taskSpans = spans.filter(_.getName.startsWith("spark.task"))
    taskSpans should have size 2
  }

  test("full event sequence records metrics with hydrated attributes") {
    processor.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None))

    val stageInfo = createStageInfo(stageId = 0, attemptNumber = 0, numTasks = 2)
    val jobProps = new Properties()
    processor.onJobStart(SparkListenerJobStart(jobId = 0, time = 2000L, stageInfos = Seq(stageInfo), properties = jobProps))
    processor.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))

    processor.onTaskEnd(createTaskEndWithMetrics(0, 0, 0, failed = false, inputBytes = 100L, gcTime = 25L))
    processor.onTaskEnd(createTaskEndWithMetrics(0, 0, 1, failed = false, inputBytes = 200L, gcTime = 10L))

    stageInfo.completionTime = Some(3000L)
    processor.onStageCompleted(SparkListenerStageCompleted(stageInfo))
    processor.onJobEnd(SparkListenerJobEnd(jobId = 0, time = 3500L, JobSucceeded))

    val metrics = otel.metricReader.collectAllMetrics().asScala

    // Job duration should have result attr
    val jobDuration = metrics.find(_.getName == "spark.job.duration")
    jobDuration shouldBe defined
    val jobPoint = jobDuration.get.getHistogramData.getPoints.asScala.head
    jobPoint.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.job.result")) shouldBe "succeeded"

    // Stage input bytes aggregate
    val stageInput = metrics.find(_.getName == "spark.stage.input.bytes")
    stageInput shouldBe defined
    stageInput.get.getLongSumData.getPoints.asScala.map(_.getValue).sum shouldBe 300L

    // Task GC time recorded
    val gcTime = metrics.find(_.getName == "spark.task.jvm_gc_time")
    gcTime shouldBe defined
  }

  test("listener startup throws when endpoint validation is enabled and endpoint is unreachable") {
    val conf = new SparkConf(false)
      .set("spark.otel.connection.validate", "true")
      .set("spark.otel.exporter.otlp.endpoint", "http://127.0.0.1:1")
    val listener = new OtelSparkListener(conf)
    val event = SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None)
    val ex = intercept[Exception] {
      listener.onApplicationStart(event)
    }
    ex.getMessage.toLowerCase should include("could not reach")
  }

  test("listener startup throws when auth.fail.fast=true and auth resolution fails") {
    val conf = new SparkConf(false)
      .set("spark.otel.connection.validate", "false")
      .set("spark.otel.auth.fail.fast", "true")
      .set("spark.otel.auth.token", "")
    val listener = new OtelSparkListener(conf)
    val event = SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None)
    val ex = intercept[RuntimeException] {
      listener.onApplicationStart(event)
    }
    ex.getMessage should include("Static token auth FAILED")
  }

  test("listener startup makes OtelHolder available before onApplicationStart returns") {
    val conf = new SparkConf(false)
      .set("spark.otel.connection.validate", "false")
      .set("spark.otel.logs.enabled", "true")
      .set("spark.otel.metrics.enabled", "true")
      .set("spark.otel.traces.enabled", "true")

    val listener = new OtelSparkListener(conf)
    val event = SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None)

    listener.onApplicationStart(event)

    OtelHolder.get() shouldBe defined
  }

  test("sql execution start makes SQL context available before onOtherEvent returns") {
    val conf = new SparkConf(false)
      .set("spark.otel.connection.validate", "false")
      .set("spark.otel.logs.enabled", "true")
      .set("spark.otel.metrics.enabled", "true")
      .set("spark.otel.traces.enabled", "true")

    val listener = new OtelSparkListener(conf)
    listener.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None))

    val sqlStart = createSqlStart(executionId = 42L)
    listener.onOtherEvent(sqlStart)

    OtelHolder.getSqlContext(42L) shouldBe defined
  }

  test("stage submission registers executor trace context before onStageSubmitted returns") {
    val conf = new SparkConf(false)
      .set("spark.otel.connection.validate", "false")
      .set("spark.otel.logs.enabled", "true")
      .set("spark.otel.metrics.enabled", "true")
      .set("spark.otel.traces.enabled", "true")

    val listener = new OtelSparkListener(conf)
    listener.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None))

    val sqlStart = createSqlStart(executionId = 7L)
    listener.onOtherEvent(sqlStart)

    val jobProps = new Properties()
    jobProps.setProperty("spark.sql.execution.id", "7")
    val stageInfo = createStageInfo(stageId = 3, attemptNumber = 0, numTasks = 1)

    listener.onJobStart(SparkListenerJobStart(jobId = 9, time = 2000L, stageInfos = Seq(stageInfo), properties = jobProps))
    listener.onStageSubmitted(SparkListenerStageSubmitted(stageInfo))

    TraceContextRegistry.get(stageId = 3, attemptId = 0) shouldBe defined
  }

  test("application end waits for queued listener work before returning") {
    val conf = new SparkConf(false)
      .set("spark.otel.connection.validate", "false")
      .set("spark.otel.exporter.otlp.timeout", "1000")
    val listener = new OtelSparkListener(conf)
    listener.onApplicationStart(SparkListenerApplicationStart("test-app", Some("app-123"), 1000L, "user", None))

    val executorField = classOf[OtelSparkListener].getDeclaredField("executor")
    executorField.setAccessible(true)
    val exec = executorField.get(listener).asInstanceOf[ExecutorService]
    val blockerStarted = new CountDownLatch(1)
    val releaseBlocker = new CountDownLatch(1)
    exec.execute(new Runnable {
      override def run(): Unit = {
        blockerStarted.countDown()
        releaseBlocker.await(2, TimeUnit.SECONDS)
      }
    })
    blockerStarted.await(2, TimeUnit.SECONDS) shouldBe true

    val returned = new AtomicBoolean(false)
    val appEndThread = new Thread(new Runnable {
      override def run(): Unit = {
        listener.onApplicationEnd(SparkListenerApplicationEnd(2000L))
        returned.set(true)
      }
    })
    appEndThread.start()

    Thread.sleep(50)
    returned.get() shouldBe false

    releaseBlocker.countDown()
    appEndThread.join(2000L)
    returned.get() shouldBe true
  }

  // --- Helpers ---

  private def createSqlStart(executionId: Long): SparkListenerSQLExecutionStart = {
    SparkListenerSQLExecutionStart(
      executionId = executionId,
      rootExecutionId = Some(executionId),
      description = "SELECT * FROM t",
      details = "details",
      physicalPlanDescription = "Scan",
      sparkPlanInfo = null,
      time = 1500L
    )
  }

  private def createSqlEnd(executionId: Long): SparkListenerSQLExecutionEnd = {
    SparkListenerSQLExecutionEnd(executionId, time = 3800L, errorMessage = None)
  }

  private def createStageInfo(stageId: Int, attemptNumber: Int, numTasks: Int): StageInfo = {
    val info = new StageInfo(
      stageId = stageId,
      attemptId = attemptNumber,
      name = s"Stage $stageId",
      numTasks = numTasks,
      rddInfos = Seq.empty,
      parentIds = Seq.empty,
      details = "",
      resourceProfileId = 0
    )
    info.submissionTime = Some(2000L)
    info
  }

  private def createTaskEndWithMetrics(
      stageId: Int,
      stageAttemptId: Int,
      taskId: Long,
      failed: Boolean,
      inputBytes: Long = 0L,
      gcTime: Long = 0L
  ): SparkListenerTaskEnd = {
    val taskInfo = new TaskInfo(
      taskId = taskId,
      index = taskId.toInt,
      attemptNumber = 0,
      partitionId = taskId.toInt,
      launchTime = 2100L,
      executorId = "exec-1",
      host = "host-1",
      taskLocality = TaskLocality.PROCESS_LOCAL,
      speculative = false
    )
    if (failed) TestHelpers.markTaskFailed(taskInfo, 2500L)
    else TestHelpers.markTaskFinished(taskInfo, 2500L)

    val reason: TaskEndReason = if (failed) TestHelpers.createTaskKilled("test failure") else SparkSuccess
    val metrics = TestHelpers.createTaskMetrics(inputBytesRead = inputBytes, jvmGcTime = gcTime)

    SparkListenerTaskEnd(
      stageId = stageId,
      stageAttemptId = stageAttemptId,
      taskType = "ResultTask",
      reason = reason,
      taskInfo = taskInfo,
      taskExecutorMetrics = null,
      taskMetrics = metrics
    )
  }

  private def createTaskEnd(
      stageId: Int,
      stageAttemptId: Int,
      taskId: Long,
      failed: Boolean,
      speculative: Boolean = false,
      killReason: String = "test failure"
  ): SparkListenerTaskEnd = {
    val taskInfo = new TaskInfo(
      taskId = taskId,
      index = taskId.toInt,
      attemptNumber = 0,
      partitionId = taskId.toInt,
      launchTime = 2100L,
      executorId = "exec-1",
      host = "host-1",
      taskLocality = TaskLocality.PROCESS_LOCAL,
      speculative = speculative
    )
    if (failed) {
      TestHelpers.markTaskFailed(taskInfo, 2500L)
    } else {
      TestHelpers.markTaskFinished(taskInfo, 2500L)
    }

    val reason: TaskEndReason = if (failed) {
      TestHelpers.createTaskKilled(killReason)
    } else {
      SparkSuccess
    }

    SparkListenerTaskEnd(
      stageId = stageId,
      stageAttemptId = stageAttemptId,
      taskType = "ResultTask",
      reason = reason,
      taskInfo = taskInfo,
      taskExecutorMetrics = null,
      taskMetrics = null
    )
  }
}
