package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.{CodahaleOtelReporter, OtelHolder}
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import com.codahale.metrics.{Counter, MetricRegistry => CodahaleRegistry}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._

class CodahaleBridgeSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private var otel: InMemoryOtel = _
  private var codahaleRegistry: CodahaleRegistry = _
  private var reporter: CodahaleOtelReporter = _

  override def beforeEach(): Unit = {
    otel = new InMemoryOtel
    codahaleRegistry = new CodahaleRegistry()
    OtelHolder.set(otel.setup.logger, otel.setup.meter)
    reporter = CodahaleOtelReporter.create(codahaleRegistry, otel.setup.meter)
  }

  override def afterEach(): Unit = {
    OtelHolder.clear()
    if (reporter != null) reporter.close()
  }

  private def triggerReport(): Unit = reporter.report()

  private def collectMetric(name: String): Seq[io.opentelemetry.sdk.metrics.data.MetricData] =
    otel.metricReader.collectAllMetrics().asScala.toSeq.filter(_.getName == name)

  // --- OtelHolder tests ---

  test("OtelHolder set/get/clear lifecycle") {
    OtelHolder.clear()
    OtelHolder.getMeter() shouldBe None

    OtelHolder.set(otel.setup.logger, otel.setup.meter)
    OtelHolder.getMeter() shouldBe defined

    OtelHolder.clear()
    OtelHolder.getMeter() shouldBe None
  }

  // --- Gauge tests ---

  test("numeric gauge is converted to OTel gauge") {
    codahaleRegistry.register("test.gauge", new com.codahale.metrics.Gauge[java.lang.Long] {
      override def getValue: java.lang.Long = 42L
    })

    triggerReport()

    val data = collectMetric("spark.codahale.test.gauge")
    data should have size 1
  }

  test("non-numeric gauge is silently skipped") {
    codahaleRegistry.register("test.string.gauge", new com.codahale.metrics.Gauge[String] {
      override def getValue: String = "hello"
    })

    noException should be thrownBy triggerReport()
    // No metric recorded for non-numeric gauge
    collectMetric("spark.codahale.test.string.gauge") shouldBe empty
  }

  // --- Counter tests ---

  test("counter delta computation") {
    val counter = codahaleRegistry.counter("test.counter")
    counter.inc(10)

    triggerReport()
    val data1 = collectMetric("spark.codahale.test.counter")
    data1 should have size 1
    // OTel counter is cumulative: first report adds delta of 10
    data1.head.getLongSumData.getPoints.asScala.head.getValue shouldBe 10L

    // Second report: Codahale counter is now 15 (was 10), so delta is 5.
    // OTel cumulative counter will show 10 + 5 = 15.
    counter.inc(5)
    triggerReport()
    val data2 = collectMetric("spark.codahale.test.counter")
    data2 should have size 1
    data2.head.getLongSumData.getPoints.asScala.head.getValue shouldBe 15L

    // Third report with no change — delta is 0, so OTel counter stays at 15
    triggerReport()
    val data3 = collectMetric("spark.codahale.test.counter")
    data3.head.getLongSumData.getPoints.asScala.head.getValue shouldBe 15L
  }

  // --- Histogram tests ---

  test("histogram median is recorded") {
    val histogram = codahaleRegistry.histogram("test.histogram")
    (1 to 100).foreach(i => histogram.update(i))

    triggerReport()

    val data = collectMetric("spark.codahale.test.histogram")
    data should have size 1
  }

  // --- Meter (rate) tests ---

  test("codahale meter count delta is recorded") {
    val meter = codahaleRegistry.meter("test.meter")
    meter.mark(100)

    triggerReport()
    val data1 = collectMetric("spark.codahale.test.meter")
    data1 should have size 1
    data1.head.getLongSumData.getPoints.asScala.head.getValue shouldBe 100L

    // Mark 50 more — Codahale count is now 150, delta is 50.
    // OTel cumulative counter: 100 + 50 = 150
    meter.mark(50)
    triggerReport()
    val data2 = collectMetric("spark.codahale.test.meter")
    data2 should have size 1
    data2.head.getLongSumData.getPoints.asScala.head.getValue shouldBe 150L
  }

  // --- Timer tests ---

  test("timer median duration is recorded") {
    val timer = codahaleRegistry.timer("test.timer")
    val ctx = timer.time()
    Thread.sleep(10)
    ctx.stop()

    triggerReport()

    val data = collectMetric("spark.codahale.test.timer")
    data should have size 1
  }
}
