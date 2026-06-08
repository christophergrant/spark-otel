package com.databrickslabs.otel.spark

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Integration test: boots a real SparkSession with diag collection enabled,
 * sends telemetry to a real OTLP endpoint.
 *
 * Run manually: OTEL_ENDPOINT=http://192.168.2.80:4318 sbt "testOnly com.databrickslabs.otel.spark.DiagIntegrationTest"
 */
class DiagIntegrationTest extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private val endpoint = sys.env.getOrElse("OTEL_ENDPOINT", "")
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    assume(endpoint.nonEmpty, "Set OTEL_ENDPOINT to run this test")

    val conf = new SparkConf()
      .setMaster("local[2]")
      .setAppName("diag-integration-test")
      .set("spark.ui.enabled", "false")
      .set("spark.extraListeners", "com.databrickslabs.otel.spark.OtelSparkListener")
      .set("spark.otel.exporter.otlp.endpoint", endpoint)
      .set("spark.otel.exporter.otlp.protocol", "http/protobuf")
      .set("spark.otel.service.name", "diag-int-test")
      .set("spark.otel.task.mode", "hybrid")
      // Enable diag with short interval for testing
      .set("spark.otel.diag.enabled", "true")
      .set("spark.otel.diag.interval", "3")
      .set("spark.otel.diag.threadDump.enabled", "true")
      .set("spark.otel.diag.heapHisto.enabled", "true")
      .set("spark.otel.diag.heapHisto.topN", "25")

    spark = SparkSession.builder().config(conf).getOrCreate()
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      Thread.sleep(5000) // let batch processors flush
      spark.stop()
      Thread.sleep(3000) // let shutdown flush complete
    }
  }

  test("diag collection runs and exports to OTLP endpoint") {
    // Run some queries to generate activity
    spark.range(10000).createOrReplaceTempView("data")
    spark.sql("SELECT id % 10 AS bucket, COUNT(*) AS cnt FROM data GROUP BY 1").collect()
    spark.sql("SELECT SUM(id), MAX(id), MIN(id) FROM data").collect()

    // Wait for at least 2 diag collection cycles (interval=3s)
    println("Waiting for diag collections (2 cycles at 3s interval)...")
    Thread.sleep(8000)

    // Run another query
    spark.sql("SELECT id, id * 2 AS doubled FROM data WHERE id > 9000").collect()

    println("Queries complete. Diag log records should include jvm.thread_dump and jvm.heap_histogram.")
    println(s"Check Loki/Grafana at the configured endpoint for service_name=diag-int-test")
    succeed
  }
}
