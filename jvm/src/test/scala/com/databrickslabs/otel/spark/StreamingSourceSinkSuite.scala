package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.streaming.StreamingMetricsRecorder
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import io.opentelemetry.api.common.AttributeKey
import org.apache.spark.SparkConf
import org.apache.spark.sql.streaming.StreamingTestHelpers
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

class StreamingSourceSinkSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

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

  test("per-source metrics are recorded with source.description dimension") {
    val recorder = new StreamingMetricsRecorder(otel.setup.meter)
    val sources = Array(
      StreamingTestHelpers.createSourceProgress(
        description = "KafkaV2[Subscribe[orders]]",
        numInputRows = 500L,
        inputRowsPerSecond = 50.0
      ),
      StreamingTestHelpers.createSourceProgress(
        description = "KafkaV2[Subscribe[events]]",
        numInputRows = 300L,
        inputRowsPerSecond = 30.0
      )
    )
    val event = StreamingTestHelpers.createQueryProgressEvent(sources = sources)
    recorder.record(event.progress)

    val metrics = otel.metricReader.collectAllMetrics().asScala

    val sourceInput = metrics.find(_.getName == "spark.streaming.source.input_rows")
    sourceInput shouldBe defined
    val points = sourceInput.get.getLongSumData.getPoints.asScala
    points should have size 2
  }

  test("sink output rows are recorded as a metric") {
    val recorder = new StreamingMetricsRecorder(otel.setup.meter)
    val event = StreamingTestHelpers.createQueryProgressEvent(
      sinkDescription = "DeltaSink[/data/output]",
      sinkOutputRows = 1200L
    )
    recorder.record(event.progress)

    val metrics = otel.metricReader.collectAllMetrics().asScala

    val sinkRows = metrics.find(_.getName == "spark.streaming.sink.output_rows")
    sinkRows shouldBe defined
    val point = sinkRows.get.getLongSumData.getPoints.asScala.head
    point.getValue shouldBe 1200L
    point.getAttributes.get(AttributeKey.stringKey("spark.streaming.sink.description")) shouldBe "DeltaSink[/data/output]"
  }

  test("Kafka offset lag is computed from latestOffset - endOffset") {
    val recorder = new StreamingMetricsRecorder(otel.setup.meter)
    val lag = recorder.computeOffsetLag(
      """{"orders":{"0":150,"1":250}}""",
      """{"orders":{"0":100,"1":200}}"""
    )
    lag should have size 2
    lag should contain(("orders", 0, 50L))
    lag should contain(("orders", 1, 50L))
  }

  test("Kafka offset lag handles multiple topics") {
    val recorder = new StreamingMetricsRecorder(otel.setup.meter)
    val lag = recorder.computeOffsetLag(
      """{"orders":{"0":200},"events":{"0":500}}""",
      """{"orders":{"0":190},"events":{"0":480}}"""
    )
    lag should have size 2
    lag should contain(("orders", 0, 10L))
    lag should contain(("events", 0, 20L))
  }

  test("Kafka offset lag returns empty for null offsets") {
    val recorder = new StreamingMetricsRecorder(otel.setup.meter)
    recorder.computeOffsetLag(null, """{"t":{"0":1}}""") shouldBe empty
    recorder.computeOffsetLag("""{"t":{"0":1}}""", null) shouldBe empty
  }

  test("Kafka offset lag returns empty for non-JSON offsets") {
    val recorder = new StreamingMetricsRecorder(otel.setup.meter)
    recorder.computeOffsetLag("not-json", "also-not-json") shouldBe empty
    recorder.computeOffsetLag("0", "100") shouldBe empty
  }

  test("per-source attributes are included in progress log") {
    val listener = new OtelStreamingQueryListener(defaultConf)
    val sources = Array(
      StreamingTestHelpers.createSourceProgress(
        description = "KafkaV2[Subscribe[orders]]",
        numInputRows = 500L,
        endOffset = """{"orders":{"0":100}}""",
        latestOffset = """{"orders":{"0":150}}"""
      )
    )
    val event = StreamingTestHelpers.createQueryProgressEvent(sources = sources)
    listener.onQueryProgress(event)

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val attrs = logs.head.getAttributes
    attrs.get(AttributeKey.longKey("spark.streaming.source_count")) shouldBe 1L
    attrs.get(AttributeKey.stringKey("spark.streaming.source.0.description")) shouldBe "KafkaV2[Subscribe[orders]]"
    attrs.get(AttributeKey.longKey("spark.streaming.source.0.num_input_rows")) shouldBe 500L
  }
}
