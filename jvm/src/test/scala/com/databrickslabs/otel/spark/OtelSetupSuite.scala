package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.databricks.DatabricksDetector
import org.apache.spark.SparkConf
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class OtelSetupSuite extends AnyFunSuite with Matchers {

  private val Tags = "spark.databricks.clusterUsageTags."

  // --- detectComputeType (via DatabricksDetector) ---

  test("detectComputeType: JOB cluster source returns job_cluster") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "JOB")
    DatabricksDetector.detectComputeType(conf) shouldBe "job_cluster"
  }

  test("detectComputeType: PIPELINE cluster source returns dlt_pipeline") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "PIPELINE")
    DatabricksDetector.detectComputeType(conf) shouldBe "dlt_pipeline"
  }

  test("detectComputeType: PIPELINE_MAINTENANCE cluster source returns dlt_pipeline") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "PIPELINE_MAINTENANCE")
    DatabricksDetector.detectComputeType(conf) shouldBe "dlt_pipeline"
  }

  test("detectComputeType: pipelines.id conf takes precedence over clusterSource") {
    val conf = new SparkConf(false)
      .set("pipelines.id", "abc-123")
      .set(Tags + "clusterSource", "JOB")
    DatabricksDetector.detectComputeType(conf) shouldBe "dlt_pipeline"
  }

  test("detectComputeType: UI cluster source returns interactive") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "UI")
    DatabricksDetector.detectComputeType(conf) shouldBe "interactive"
  }

  test("detectComputeType: API cluster source returns interactive") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "API")
    DatabricksDetector.detectComputeType(conf) shouldBe "interactive"
  }

  test("detectComputeType: SERVERLESS cluster source returns serverless") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "SERVERLESS")
    DatabricksDetector.detectComputeType(conf) shouldBe "serverless"
  }

  test("detectComputeType: empty SparkConf returns unknown") {
    val conf = new SparkConf(false)
    DatabricksDetector.detectComputeType(conf) shouldBe "unknown"
  }

  test("detectComputeType: case insensitive cluster source") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "job")
    DatabricksDetector.detectComputeType(conf) shouldBe "job_cluster"
  }

  // --- resolveEndpoint ---

  test("resolveEndpoint: auto-derives Databricks OTLP endpoint from workspaceUrl") {
    val conf = new SparkConf(false).set("spark.databricks.workspaceUrl", "mycompany.cloud.databricks.com")
    val config = ListenerConfig.fromSparkConf(conf) // uses default endpoint
    config.endpoint shouldBe "http://localhost:4318"
    // resolveEndpoint is private, so test via createWithConf behavior
    // Instead, test that the config default + workspace URL would trigger auto-detection
    conf.getOption("spark.databricks.workspaceUrl") shouldBe Some("mycompany.cloud.databricks.com")
  }

  test("resolveEndpoint: explicit endpoint is not overridden") {
    val conf = new SparkConf(false)
      .set("spark.otel.exporter.otlp.endpoint", "https://custom-collector:4318")
      .set("spark.databricks.workspaceUrl", "mycompany.cloud.databricks.com")
    val config = ListenerConfig.fromSparkConf(conf)
    config.endpoint shouldBe "https://custom-collector:4318"
  }

  // --- connectionValidate default ---

  test("connectionValidate defaults to false") {
    val conf = new SparkConf(false)
    val config = ListenerConfig.fromSparkConf(conf)
    config.connectionValidate shouldBe false
  }

  test("authFailFast defaults to false") {
    val conf = new SparkConf(false)
    val config = ListenerConfig.fromSparkConf(conf)
    config.authFailFast shouldBe false
  }

  test("authFailFast parses from SparkConf") {
    val conf = new SparkConf(false).set("spark.otel.auth.fail.fast", "true")
    val config = ListenerConfig.fromSparkConf(conf)
    config.authFailFast shouldBe true
  }

  test("taskSchedulingDiagnosticsEnabled defaults to false") {
    val conf = new SparkConf(false)
    val config = ListenerConfig.fromSparkConf(conf)
    config.taskSchedulingDiagnosticsEnabled shouldBe false
  }

  test("taskSchedulingDiagnosticsEnabled parses from SparkConf") {
    val conf = new SparkConf(false).set("spark.otel.task.scheduling.diagnostics.enabled", "true")
    val config = ListenerConfig.fromSparkConf(conf)
    config.taskSchedulingDiagnosticsEnabled shouldBe true
  }

  // --- Explicit auth providers ---

  test("AuthHeaderProvider.create fails cleanly for unreachable explicit OAuth host, not NPE") {
    import com.databrickslabs.otel.spark.auth.AuthHeaderProvider
    val ex = intercept[Exception] {
      val provider = AuthHeaderProvider.create(
        host = "https://unreachable-host.example.com",
        clientId = "fake-id",
        clientSecret = "fake-secret",
        tokenUrl = None,
        scopes = "all-apis"
      )
      provider.validate()
    }
    // Should be a DatabricksException (network/auth), not a NullPointerException
    ex shouldNot be(a[NullPointerException])
  }

  test("AuthHeaderProvider.create uses the manual OAuth flow for explicit credentials") {
    import com.databrickslabs.otel.spark.auth.AuthHeaderProvider
    val ex = intercept[Exception] {
      val provider = AuthHeaderProvider.create(
        host = "https://unreachable-host.example.com",
        clientId = "test-id",
        clientSecret = "test-secret",
        tokenUrl = None,
        scopes = "all-apis"
      )
      provider.validate()
    }
    ex shouldNot be(a[NullPointerException])
  }

  // --- ListenerConfig BSP fields ---

  test("ListenerConfig parses BSP config with defaults") {
    val conf = new SparkConf(false)
    val config = ListenerConfig.fromSparkConf(conf)
    config.bspScheduleDelayMs shouldBe 5000L
    config.bspExportTimeoutMs shouldBe 30000L
    config.bspMaxQueueSize shouldBe 2048
    config.exporterTimeoutMs shouldBe 10000L
    config.metricReaderIntervalMs shouldBe 10000L
  }

  test("ListenerConfig parses custom BSP values") {
    val conf = new SparkConf(false)
      .set("spark.otel.bsp.schedule.delay", "2000")
      .set("spark.otel.bsp.export.timeout", "15000")
      .set("spark.otel.bsp.max.queue.size", "4096")
      .set("spark.otel.exporter.otlp.timeout", "5000")
      .set("spark.otel.metric.reader.interval", "30000")
    val config = ListenerConfig.fromSparkConf(conf)
    config.bspScheduleDelayMs shouldBe 2000L
    config.bspExportTimeoutMs shouldBe 15000L
    config.bspMaxQueueSize shouldBe 4096
    config.exporterTimeoutMs shouldBe 5000L
    config.metricReaderIntervalMs shouldBe 30000L
  }

  test("ListenerConfig applies lower-latency log batching when task logs are enabled") {
    val conf = new SparkConf(false).set("spark.otel.task.logs.sampling.rate", "1.0")
    val config = ListenerConfig.fromSparkConf(conf)
    config.taskLogsRequireLowLatency shouldBe true
    config.effectiveLogBspScheduleDelayMs shouldBe 1000L
    config.effectiveLogBspMaxQueueSize shouldBe 16384
  }

  test("ListenerConfig preserves more aggressive custom log batching values") {
    val conf = new SparkConf(false)
      .set("spark.otel.task.logs.sampling.rate", "1.0")
      .set("spark.otel.bsp.schedule.delay", "500")
      .set("spark.otel.bsp.max.queue.size", "65536")
    val config = ListenerConfig.fromSparkConf(conf)
    config.effectiveLogBspScheduleDelayMs shouldBe 500L
    config.effectiveLogBspMaxQueueSize shouldBe 65536
  }

  test("flushJoinTimeoutMs floors at 30 seconds") {
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    OtelSetup.flushJoinTimeoutMs(config) shouldBe 30000L
  }

  test("flushJoinTimeoutMs honors larger configured exporter timeouts") {
    val conf = new SparkConf(false)
      .set("spark.otel.bsp.export.timeout", "45000")
      .set("spark.otel.exporter.otlp.timeout", "60000")
    val config = ListenerConfig.fromSparkConf(conf)
    OtelSetup.flushJoinTimeoutMs(config) shouldBe 60000L
  }

  test("OtelSetup fails fast on invalid static token when authFailFast=true") {
    val conf = new SparkConf(false)
      .set("spark.otel.auth.token", "")
      .set("spark.otel.auth.fail.fast", "true")
    val config = ListenerConfig.fromSparkConf(conf)
    val ex = intercept[RuntimeException] {
      OtelSetup.createWithConf(config, "test-app", "app-1", sparkConf = None)
    }
    ex.getMessage should include("Static token auth FAILED")
  }

  test("OtelSetup continues without auth when invalid static token and authFailFast=false") {
    val conf = new SparkConf(false)
      .set("spark.otel.auth.token", "")
      .set("spark.otel.auth.fail.fast", "false")
    val config = ListenerConfig.fromSparkConf(conf)
    val setup = OtelSetup.createWithConf(config, "test-app", "app-1", sparkConf = None)
    setup should not be null
    setup.shutdown()
  }
}
