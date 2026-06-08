package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.{MetricsRecorder, MetricsRegistry}
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import com.databrickslabs.otel.spark.trace.SpanManager
import org.apache.spark.scheduler._
import org.apache.spark.{TestHelpers, Success => SparkSuccess}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

class MetricsRecorderSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private var otel: InMemoryOtel = _
  private var recorder: MetricsRecorder = _

  override def beforeEach(): Unit = {
    otel = new InMemoryOtel
    recorder = new MetricsRecorder(new MetricsRegistry(otel.setup.meter))
  }

  // --- Helpers ---

  private def collectMetric(name: String): Seq[io.opentelemetry.sdk.metrics.data.MetricData] = {
    otel.metricReader.collectAllMetrics().asScala.toSeq.filter(_.getName == name)
  }

  private def createStageInfo(stageId: Int, attemptNumber: Int, numTasks: Int, failed: Boolean = false): StageInfo = {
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
    info.submissionTime = Some(1000L)
    info.completionTime = Some(2000L)
    if (failed) {
      info.failureReason = Some("test failure")
    }
    info
  }

  private def createTaskEnd(
      stageId: Int,
      stageAttemptId: Int,
      taskId: Long,
      failed: Boolean = false,
      executorId: String = "exec-1",
      host: String = "host-1",
      metrics: org.apache.spark.executor.TaskMetrics = null
  ): SparkListenerTaskEnd = {
    val taskInfo = new TaskInfo(
      taskId = taskId,
      index = taskId.toInt,
      attemptNumber = 0,
      partitionId = taskId.toInt,
      launchTime = 2100L,
      executorId = executorId,
      host = host,
      taskLocality = TaskLocality.PROCESS_LOCAL,
      speculative = false
    )
    if (failed) {
      TestHelpers.markTaskFailed(taskInfo, 2500L)
    } else {
      TestHelpers.markTaskFinished(taskInfo, 2500L)
    }

    val reason: org.apache.spark.TaskEndReason = if (failed) {
      TestHelpers.createTaskKilled("test failure")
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
      taskMetrics = metrics
    )
  }

  // --- Job tests ---

  test("recordJobDuration records duration with job.result attribute") {
    val jobEnd = SparkListenerJobEnd(jobId = 0, time = 3000L, JobSucceeded)
    recorder.recordJobDuration(jobEnd, startTimeMs = 1000L)

    val metricData = collectMetric("spark.job.duration")
    metricData should have size 1
    val points = metricData.head.getHistogramData.getPoints.asScala
    points should have size 1
    val point = points.head
    point.getSum shouldBe 2000.0
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.job.result")) shouldBe "succeeded"
  }

  test("recordJobDuration sets failed result for non-succeeded jobs") {
    val jobEnd = SparkListenerJobEnd(
      jobId = 1,
      time = 5000L,
      JobFailed(new Exception("boom"))
    )
    recorder.recordJobDuration(jobEnd, startTimeMs = 2000L)

    val metricData = collectMetric("spark.job.duration")
    metricData should have size 1
    val points = metricData.head.getHistogramData.getPoints.asScala
    val point = points.head
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.job.result")) shouldBe "failed"
  }

  test("recordJobDuration increments job count") {
    recorder.recordJobDuration(SparkListenerJobEnd(0, 2000L, JobSucceeded), 1000L)
    recorder.recordJobDuration(SparkListenerJobEnd(1, 3000L, JobSucceeded), 2000L)

    val metricData = collectMetric("spark.job.count")
    metricData should have size 1
    val points = metricData.head.getLongSumData.getPoints.asScala
    val total = points.map(_.getValue).sum
    total shouldBe 2L
  }

  // --- Stage tests ---

  test("recordStageMetrics includes bounded stage attributes and status") {
    val info = createStageInfo(0, 0, 10)
    recorder.recordStageMetrics(SparkListenerStageCompleted(info))

    val metricData = collectMetric("spark.stage.duration")
    metricData should have size 1
    val points = metricData.head.getHistogramData.getPoints.asScala
    val point = points.head
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.stage.name")) shouldBe null
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.stage.status")) shouldBe "succeeded"
  }

  test("recordStageMetrics sets failed status when stage has failure reason") {
    val info = createStageInfo(0, 0, 10, failed = true)
    recorder.recordStageMetrics(SparkListenerStageCompleted(info))

    val metricData = collectMetric("spark.stage.duration")
    val points = metricData.head.getHistogramData.getPoints.asScala
    points.head.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.stage.status")) shouldBe "failed"
  }

  test("recordStageMetrics increments stage count") {
    recorder.recordStageMetrics(SparkListenerStageCompleted(createStageInfo(0, 0, 5)))
    recorder.recordStageMetrics(SparkListenerStageCompleted(createStageInfo(1, 0, 3)))

    val metricData = collectMetric("spark.stage.count")
    metricData should have size 1
    val total = metricData.head.getLongSumData.getPoints.asScala.map(_.getValue).sum
    total shouldBe 2L
  }

  // --- Task tests ---

  test("recordTaskMetrics includes stage-level attributes") {
    val event = createTaskEnd(0, 0, 0, executorId = "exec-42", host = "worker-3")
    recorder.recordTaskMetrics(event)

    val metricData = collectMetric("spark.task.duration")
    metricData should have size 1
    val points = metricData.head.getHistogramData.getPoints.asScala
    val point = points.head
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.longKey("spark.stage.id")) shouldBe 0L
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.longKey("spark.stage.attempt.id")) shouldBe 0L
  }

  test("recordTaskMetrics sets task.failed attribute") {
    recorder.recordTaskMetrics(createTaskEnd(0, 0, 0, failed = true))

    val metricData = collectMetric("spark.task.duration")
    val points = metricData.head.getHistogramData.getPoints.asScala
    points.head.getAttributes.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.task.failed")) shouldBe true
  }

  test("recorded metrics include Databricks run ids from span manager context") {
    val spanManager = new SpanManager(otel.setup.tracer)
    recorder = new MetricsRecorder(new MetricsRegistry(otel.setup.meter), Some(spanManager))

    val props = new java.util.Properties()
    props.setProperty("databricks.job.run.id", "parent-run-123")
    props.setProperty("databricks.job.run.task.id", "task-run-456")

    spanManager.startJobSpan(0, None, Seq(0), jobProperties = props)
    spanManager.startStageSpan(0, 0, "Stage 0", 1)

    recorder.recordTaskMetrics(createTaskEnd(0, 0, 0))
    recorder.recordStageMetrics(SparkListenerStageCompleted(createStageInfo(0, 0, 1)))
    recorder.recordJobDuration(SparkListenerJobEnd(0, 3000L, JobSucceeded), 1000L)

    val taskPoint = collectMetric("spark.task.duration").head.getHistogramData.getPoints.asScala.head
    val stagePoint = collectMetric("spark.stage.duration").head.getHistogramData.getPoints.asScala.head
    val jobPoint = collectMetric("spark.job.duration").head.getHistogramData.getPoints.asScala.head
    val jobRunKey = io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.run.id")
    val taskRunKey = io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.run.task.id")

    Seq(taskPoint, stagePoint, jobPoint).foreach { point =>
      point.getAttributes.get(jobRunKey) shouldBe "parent-run-123"
      point.getAttributes.get(taskRunKey) shouldBe "task-run-456"
    }
  }

  test("recordTaskMetrics records jvm_gc_time histogram") {
    val metrics = TestHelpers.createTaskMetrics(
      jvmGcTime = 50L,
      executorRunTime = 200L,
      peakExecutionMemory = 1024L * 1024L,
      executorDeserializeTime = 10L,
      resultSerializationTime = 5L
    )
    recorder.recordTaskMetrics(createTaskEnd(0, 0, 0, metrics = metrics))

    collectMetric("spark.task.jvm_gc_time").head.getHistogramData.getPoints.asScala.head.getSum shouldBe 50.0
  }

  // --- Stage aggregates ---

  test("stage aggregates accumulate from task metrics and flush on stage complete") {
    val m1 = TestHelpers.createTaskMetrics(
      inputBytesRead = 100L, shuffleBytesRead = 50L,
      inputRecordsRead = 1000L, shuffleRecordsRead = 500L
    )
    val m2 = TestHelpers.createTaskMetrics(
      inputBytesRead = 200L, shuffleBytesWritten = 75L,
      inputRecordsRead = 2000L, shuffleRecordsWritten = 750L
    )

    recorder.recordTaskMetrics(createTaskEnd(0, 0, 0, metrics = m1))
    recorder.recordTaskMetrics(createTaskEnd(0, 0, 1, metrics = m2))
    recorder.recordStageMetrics(SparkListenerStageCompleted(createStageInfo(0, 0, 2)))

    val inputData = collectMetric("spark.stage.input.bytes")
    inputData should have size 1
    inputData.head.getLongSumData.getPoints.asScala.map(_.getValue).sum shouldBe 300L

    val shuffleReadData = collectMetric("spark.stage.shuffle.read.bytes")
    shuffleReadData should have size 1
    shuffleReadData.head.getLongSumData.getPoints.asScala.map(_.getValue).sum shouldBe 50L

    val shuffleWriteData = collectMetric("spark.stage.shuffle.write.bytes")
    shuffleWriteData should have size 1
    shuffleWriteData.head.getLongSumData.getPoints.asScala.map(_.getValue).sum shouldBe 75L

    // Record counts
    val inputRecords = collectMetric("spark.stage.input.records")
    inputRecords should have size 1
    inputRecords.head.getLongSumData.getPoints.asScala.map(_.getValue).sum shouldBe 3000L

    val shuffleReadRecords = collectMetric("spark.stage.shuffle.read.records")
    shuffleReadRecords should have size 1
    shuffleReadRecords.head.getLongSumData.getPoints.asScala.map(_.getValue).sum shouldBe 500L

    val shuffleWriteRecords = collectMetric("spark.stage.shuffle.write.records")
    shuffleWriteRecords should have size 1
    shuffleWriteRecords.head.getLongSumData.getPoints.asScala.map(_.getValue).sum shouldBe 750L
  }

  test("stage output record counts accumulate and flush") {
    val m1 = TestHelpers.createTaskMetrics(outputBytesWritten = 400L, outputRecordsWritten = 4000L)

    recorder.recordTaskMetrics(createTaskEnd(0, 0, 0, metrics = m1))
    recorder.recordStageMetrics(SparkListenerStageCompleted(createStageInfo(0, 0, 1)))

    val outputRecords = collectMetric("spark.stage.output.records")
    outputRecords should have size 1
    outputRecords.head.getLongSumData.getPoints.asScala.map(_.getValue).sum shouldBe 4000L
  }

  // --- Executor tests ---

  test("executorAdded includes executor ID") {
    recorder.executorAdded("exec-1")

    val metricData = collectMetric("spark.executor.count")
    metricData should have size 1
    val points = metricData.head.getLongSumData.getPoints.asScala
    val point = points.head
    point.getValue shouldBe 1L
    point.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.executor.id")) shouldBe "exec-1"
  }

  test("executorRemoved cancels executorAdded") {
    recorder.executorAdded("exec-1")
    recorder.executorRemoved("exec-1")

    val metricData = collectMetric("spark.executor.count")
    metricData should have size 1
    val points = metricData.head.getLongSumData.getPoints.asScala
    val point = points.find(_.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.executor.id")) == "exec-1")
    point.get.getValue shouldBe 0L
  }
}
