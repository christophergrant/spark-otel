package com.databrickslabs.otel.spark

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Integration test that sends real OTLP data to a Databricks workspace.
 * Run manually: sbt "testOnly com.databrickslabs.otel.spark.DatabricksExportTest"
 *
 * Requires env vars:
 *   OTEL_ENDPOINT  - e.g. https://my-workspace.cloud.databricks.com/api/2.0/otel
 *   OTEL_CLIENT_ID
 *   OTEL_CLIENT_SECRET
 *   SPARK_OTEL_DATABRICKS_TRACES_TABLE  - e.g. main.otel.otel_spans
 *   SPARK_OTEL_DATABRICKS_LOGS_TABLE
 *   SPARK_OTEL_DATABRICKS_METRICS_TABLE
 */
class DatabricksExportTest extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private val endpoint = sys.env.getOrElse("OTEL_ENDPOINT", "")
  private val clientId = sys.env.getOrElse("OTEL_CLIENT_ID", "")
  private val clientSecret = sys.env.getOrElse("OTEL_CLIENT_SECRET", "")
  private val authToken = sys.env.getOrElse("OTEL_AUTH_TOKEN", "")
  private val tracesTable = sys.env.getOrElse("SPARK_OTEL_DATABRICKS_TRACES_TABLE", "")
  private val logsTable = sys.env.getOrElse("SPARK_OTEL_DATABRICKS_LOGS_TABLE", "")
  private val metricsTable = sys.env.getOrElse("SPARK_OTEL_DATABRICKS_METRICS_TABLE", "")

  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    assume(endpoint.nonEmpty, "Set OTEL_ENDPOINT to run this test")

    val conf = new SparkConf()
      .setMaster("local[2]")
      .setAppName("databricks-export-test")
      .set("spark.ui.enabled", "false")
      .set("spark.extraListeners", "com.databrickslabs.otel.spark.OtelSparkListener")
      .set("spark.otel.exporter.otlp.endpoint", endpoint)
      .set("spark.otel.exporter.otlp.protocol", "http/protobuf")
      .set("spark.otel.task.mode", "hybrid")
      .set("spark.otel.service.name", "otel-export-test")
      .set("spark.otel.databricks.traces.table", tracesTable)
      .set("spark.otel.databricks.logs.table", logsTable)
      .set("spark.otel.databricks.metrics.table", metricsTable)

    // Auth: prefer bearer token, fall back to OAuth client credentials
    if (authToken.nonEmpty) {
      conf.set("spark.otel.exporter.otlp.headers", s"Authorization=Bearer $authToken")
    } else {
      if (clientId.nonEmpty) conf.set("spark.otel.auth.client.id", clientId)
      if (clientSecret.nonEmpty) conf.set("spark.otel.auth.client.secret", clientSecret)
    }

    // Enable Codahale-to-OTel bridge
    conf.set("spark.metrics.conf.*.sink.otel.class", "org.apache.spark.metrics.sink.OtelCodahaleSink")
    conf.set("spark.metrics.conf.*.sink.otel.period", "5")
    conf.set("spark.metrics.conf.*.sink.otel.unit", "seconds")

    spark = SparkSession.builder().config(conf).getOrCreate()
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      Thread.sleep(5000)
      spark.stop()
      Thread.sleep(3000)
    }
  }

  test("run queries and export to Databricks OTLP endpoint") {
    spark.range(10000).createOrReplaceTempView("data")
    spark.sql("SELECT id % 10 AS bucket, COUNT(*) AS cnt FROM data GROUP BY 1").collect()
    spark.sql("SELECT SUM(id), MAX(id), MIN(id) FROM data").collect()

    // Wait for Codahale sink to tick (retry delay + poll period)
    println("Waiting for Codahale bridge to report...")
    Thread.sleep(12000)

    println("Queries executed. Check your Databricks tables:")
    println(s"  Traces: $tracesTable")
    println(s"  Logs:   $logsTable")
    println(s"  Metrics: $metricsTable")
  }
}
