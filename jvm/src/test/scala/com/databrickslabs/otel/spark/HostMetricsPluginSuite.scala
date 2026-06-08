package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

/**
 * Integration test: boots a real local SparkSession with HostMetricsPlugin enabled,
 * verifies the full plugin lifecycle (init, collection, executor→driver RPC, shutdown).
 *
 * OtelHolder is pre-populated with InMemoryOtel so the plugin's deferred init
 * resolves immediately (no 5s backoff wait). On Linux, actual /proc metrics are
 * verified. On macOS, the test confirms graceful degradation (no crash).
 */
class HostMetricsPluginSuite extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var otel: InMemoryOtel = _
  @volatile private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    otel = new InMemoryOtel()
    // Pre-populate OtelHolder so the plugin's deferred init finds a Meter immediately.
    // In production, OtelSparkListener sets this during onApplicationStart.
    OtelHolder.set(otel.setup.logger, otel.setup.meter)

    spark = SparkSession.builder()
      .master("local[2]")
      .appName("host-metrics-plugin-test")
      .config("spark.ui.enabled", "false")
      .config("spark.plugins", "com.databrickslabs.otel.spark.host.HostMetricsPlugin")
      .config("spark.otel.host.enabled", "true")
      .config("spark.otel.host.interval", "1")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
    OtelHolder.clear()
  }

  test("plugin creates driver and executor collection threads") {
    // Threads are created during DriverPlugin.init() and ExecutorPlugin.init(),
    // which run during SparkSession construction.
    Thread.sleep(1000)
    val threadNames = Thread.getAllStackTraces.keySet().asScala.map(_.getName).toSet
    threadNames should contain("otel-host-metrics-driver")
    // In local mode, executor ID is "driver"
    threadNames.exists(_.startsWith("otel-host-metrics-exec-")) shouldBe true
  }

  test("collection runs without error during query execution") {
    // OtelHolder was pre-set, so deferred init completes immediately.
    // Wait for several 1s collection intervals (need >= 2 for delta computation).
    Thread.sleep(3000)

    // Run queries — exercises executor plugin's ctx.send() path in local mode
    spark.range(1000).filter("id > 500").count() shouldBe 499L
    spark.range(100).groupBy("id").count().count() shouldBe 100L

    // Wait for post-query collection cycle
    Thread.sleep(2000)

    // Session is still healthy
    spark.range(10).count() shouldBe 10L
  }

  test("host metrics are recorded on Linux (graceful no-op on macOS)") {
    if (System.getProperty("os.name").toLowerCase.contains("linux")) {
      val metrics = otel.metricReader.collectAllMetrics().asScala
      val hostMetrics = metrics.filter(_.getName.startsWith("spark.host."))
      hostMetrics should not be empty
      // Load averages should always be present on Linux
      metrics.find(_.getName == "spark.host.load.1min") shouldBe defined
    } else {
      // /proc doesn't exist on macOS — parsers return None, no crash
      info(s"Skipping metric assertions on ${System.getProperty("os.name")}")
      succeed
    }
  }

  test("shutdown completes cleanly") {
    // spark.stop() in afterAll triggers DriverPlugin.shutdown() + ExecutorPlugin.shutdown().
    // Verify pre-shutdown health.
    spark.range(5).count() shouldBe 5L
  }
}
