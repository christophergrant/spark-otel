package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.logs.Severity
import org.apache.spark.SparkConf
import org.apache.spark.sql.streaming.StreamingTestHelpers
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.jdk.CollectionConverters._

class OtelStreamingQueryListenerSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private var otel: InMemoryOtel = _

  private def defaultConf: SparkConf = new SparkConf()
    .set("spark.otel.streaming.enabled", "true")
    .set("spark.otel.logs.enabled", "true")
    .set("spark.otel.metrics.enabled", "true")

  override def beforeEach(): Unit = {
    otel = new InMemoryOtel
    OtelHolder.set(otel.setup.logger, otel.setup.meter)
  }

  override def afterEach(): Unit = {
    OtelHolder.clear()
  }

  test("QueryStartedEvent emits log record with correct attributes") {
    val listener = new OtelStreamingQueryListener(defaultConf)
    val id = UUID.randomUUID()
    val runId = UUID.randomUUID()
    val event = StreamingTestHelpers.createQueryStartedEvent(id, runId, "my-query")

    listener.onQueryStarted(event)

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val log = logs.head
    log.getSeverity shouldBe Severity.INFO
    log.getBodyValue.asString() should include(id.toString)

    val attrs = log.getAttributes
    attrs.get(AttributeKey.stringKey("spark.streaming.query.id")) shouldBe id.toString
    attrs.get(AttributeKey.stringKey("spark.streaming.query.run_id")) shouldBe runId.toString
    attrs.get(AttributeKey.stringKey("spark.streaming.query.name")) shouldBe "my-query"
    attrs.get(AttributeKey.stringKey("event.name")) shouldBe "streaming.query.started"
  }

  test("QueryProgressEvent emits log record with progress attributes") {
    val listener = new OtelStreamingQueryListener(defaultConf)
    val id = UUID.randomUUID()
    val runId = UUID.randomUUID()
    val event = StreamingTestHelpers.createQueryProgressEvent(
      id = id, runId = runId, name = "progress-query",
      batchId = 42L, batchDuration = 1500L,
      inputRowsPerSecond = 150.0, processedRowsPerSecond = 300.0,
      numInputRows = 2000L,
      stateMemoryBytes = 4096L, stateNumRows = 100L,
      sinkDescription = "my-sink", sinkOutputRows = 800L
    )

    listener.onQueryProgress(event)

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val log = logs.head
    log.getSeverity shouldBe Severity.INFO

    val attrs = log.getAttributes
    attrs.get(AttributeKey.stringKey("event.name")) shouldBe "streaming.query.progress"
    attrs.get(AttributeKey.longKey("spark.streaming.batch_id")) shouldBe 42L
    attrs.get(AttributeKey.longKey("spark.streaming.batch_duration_ms")) shouldBe 1500L
    attrs.get(AttributeKey.doubleKey("spark.streaming.input_rows_per_second")) shouldBe 150.0
    attrs.get(AttributeKey.doubleKey("spark.streaming.processed_rows_per_second")) shouldBe 300.0
    attrs.get(AttributeKey.longKey("spark.streaming.num_input_rows")) shouldBe 2000L

    // Duration breakdown
    attrs.get(AttributeKey.longKey("spark.streaming.duration.add_batch_ms")) shouldBe 800L
    attrs.get(AttributeKey.longKey("spark.streaming.duration.query_planning_ms")) shouldBe 200L

    // Watermark
    attrs.get(AttributeKey.stringKey("spark.streaming.watermark")) shouldBe "2024-01-01T00:00:00.000Z"

    // State
    attrs.get(AttributeKey.longKey("spark.streaming.state.operator_count")) shouldBe 1L
    attrs.get(AttributeKey.longKey("spark.streaming.state.total_memory_bytes")) shouldBe 4096L
    attrs.get(AttributeKey.longKey("spark.streaming.state.total_rows")) shouldBe 100L

    // Sink
    attrs.get(AttributeKey.stringKey("spark.streaming.sink.description")) shouldBe "my-sink"
    attrs.get(AttributeKey.longKey("spark.streaming.sink.num_output_rows")) shouldBe 800L
  }

  test("QueryProgressEvent records metrics") {
    val listener = new OtelStreamingQueryListener(defaultConf)
    val event = StreamingTestHelpers.createQueryProgressEvent(
      inputRowsPerSecond = 100.0, processedRowsPerSecond = 200.0,
      batchDuration = 1000L,
      stateMemoryBytes = 8192L
    )

    listener.onQueryProgress(event)

    val metrics = otel.metricReader.collectAllMetrics().asScala

    val inputRate = metrics.find(_.getName == "spark.streaming.input_rows_per_second")
    inputRate shouldBe defined
    inputRate.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 100.0

    val processedRate = metrics.find(_.getName == "spark.streaming.processed_rows_per_second")
    processedRate shouldBe defined
    processedRate.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 200.0

    val batchDur = metrics.find(_.getName == "spark.streaming.batch_duration")
    batchDur shouldBe defined
    batchDur.get.getHistogramData.getPoints.asScala.head.getSum shouldBe 1000.0

    val stateMem = metrics.find(_.getName == "spark.streaming.state.memory_used")
    stateMem shouldBe defined
    stateMem.get.getDoubleGaugeData.getPoints.asScala.head.getValue shouldBe 8192.0
  }

  test("QueryIdleEvent emits log record") {
    val listener = new OtelStreamingQueryListener(defaultConf)
    val id = UUID.randomUUID()
    val event = StreamingTestHelpers.createQueryIdleEvent(id = id)

    listener.onQueryIdle(event)

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val log = logs.head
    log.getSeverity shouldBe Severity.INFO
    val attrs = log.getAttributes
    attrs.get(AttributeKey.stringKey("event.name")) shouldBe "streaming.query.idle"
    attrs.get(AttributeKey.stringKey("spark.streaming.query.id")) shouldBe id.toString
  }

  test("QueryTerminatedEvent without exception emits INFO log") {
    val listener = new OtelStreamingQueryListener(defaultConf)
    val event = StreamingTestHelpers.createQueryTerminatedEvent()

    listener.onQueryTerminated(event)

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1
    logs.head.getSeverity shouldBe Severity.INFO
    logs.head.getAttributes.get(AttributeKey.stringKey("event.name")) shouldBe "streaming.query.terminated"
  }

  test("QueryTerminatedEvent with exception emits ERROR log with exception attributes") {
    val listener = new OtelStreamingQueryListener(defaultConf)
    val event = StreamingTestHelpers.createQueryTerminatedEvent(
      exception = Some("Connection lost"),
      errorClassOnException = Some("STREAM_FAILED")
    )

    listener.onQueryTerminated(event)

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val log = logs.head
    log.getSeverity shouldBe Severity.ERROR
    val attrs = log.getAttributes
    attrs.get(AttributeKey.stringKey("spark.streaming.exception")) shouldBe "Connection lost"
    attrs.get(AttributeKey.stringKey("spark.streaming.error_class")) shouldBe "STREAM_FAILED"
  }

  test("streamingEnabled=false suppresses all events") {
    val conf = defaultConf.set("spark.otel.streaming.enabled", "false")
    val listener = new OtelStreamingQueryListener(conf)

    listener.onQueryStarted(StreamingTestHelpers.createQueryStartedEvent())
    listener.onQueryProgress(StreamingTestHelpers.createQueryProgressEvent())
    listener.onQueryIdle(StreamingTestHelpers.createQueryIdleEvent())
    listener.onQueryTerminated(StreamingTestHelpers.createQueryTerminatedEvent())

    otel.logExporter.getFinishedLogRecordItems.asScala shouldBe empty
    otel.metricReader.collectAllMetrics().asScala.filter(
      _.getName.startsWith("spark.streaming")
    ) shouldBe empty
  }

  test("events before OtelHolder is set are silently dropped") {
    OtelHolder.clear()
    val listener = new OtelStreamingQueryListener(defaultConf)

    listener.onQueryStarted(StreamingTestHelpers.createQueryStartedEvent())
    listener.onQueryProgress(StreamingTestHelpers.createQueryProgressEvent())

    otel.logExporter.getFinishedLogRecordItems.asScala shouldBe empty
  }

  test("events start flowing after OtelHolder is populated") {
    OtelHolder.clear()
    val listener = new OtelStreamingQueryListener(defaultConf)

    // Before OtelHolder is set — dropped
    listener.onQueryStarted(StreamingTestHelpers.createQueryStartedEvent())
    otel.logExporter.getFinishedLogRecordItems.asScala shouldBe empty

    // Now set OtelHolder
    OtelHolder.set(otel.setup.logger, otel.setup.meter)

    // After OtelHolder is set — emitted
    listener.onQueryStarted(StreamingTestHelpers.createQueryStartedEvent())
    otel.logExporter.getFinishedLogRecordItems.asScala should have size 1
  }
}
