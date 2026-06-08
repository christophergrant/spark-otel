package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.task.AdaptiveTaskSampler
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class AdaptiveTaskSamplerSuite extends AnyFunSuite with Matchers {

  private def defaultConfig(
      samplingRate: Double = 0.0, // disable probabilistic for deterministic tests
      firstN: Int = 3,
      maxSpansPerStage: Int = 100
  ): ListenerConfig = ListenerConfig(
    endpoint = "http://localhost:4318",
    protocol = "http/protobuf",
    exporterConnector = ExporterConnector.Unary,
    zerobusServerEndpoint = None,
    zerobusWorkspaceEndpoint = None,
    zerobusMaxInflight = 1024,
    zerobusRecovery = true,
    serviceName = "test",
    taskMode = TaskMode.Hybrid,
    taskSamplingRate = samplingRate,
    taskFirstN = firstN,
    maxTaskSpansPerStage = maxSpansPerStage,
    taskSchedulingDiagnosticsEnabled = false,
    tracesEnabled = true,
    metricsEnabled = true,
    logsEnabled = true,
    headers = Map.empty,
    fanoutEndpoint = None,
    fanoutProtocol = "http/protobuf",
    fanoutHeaders = Map.empty,
    authClientId = None,
    authClientSecret = None,
    authTokenUrl = None,
    authScopes = "all-apis",
    authToken = None,
    authFailFast = false,
    databricksTracesTable = None,
    databricksLogsTable = None,
    databricksMetricsTable = None,
    connectionValidate = false,
    streamingEnabled = true,
    customAttributes = Map.empty,
    hostEnabled = false,
    hostIntervalSeconds = 15,
    hostDiskDevices = None,
    hostDiskDetailedMetricsEnabled = false,
    hostShuffleServiceEnabled = false,
    hostShuffleServiceDetailedMetricsEnabled = false,
    hostNetInterfaces = None,
    hostExecutorExtendedMetricsEnabled = false,
    diagEnabled = false,
    diagIntervalSeconds = 30,
    diagThreadDumpEnabled = true,
    diagThreadDumpMaxChars = 262144,
    diagThreadDumpIncludeInternal = false,
    diagHeapHistoEnabled = true,
    diagHeapHistoTopN = 50,
    diagHeapHistoLive = true,
    executorSpansEnabled = false,
    executorTransport = "driver_rpc",
    executorSecretPropagationEnabled = false,
    logForwardingEnabled = false,
    logLevel = "WARN",
    bspScheduleDelayMs = 5000L,
    bspExportTimeoutMs = 30000L,
    bspMaxQueueSize = 2048,
    exporterTimeoutMs = 10000L,
    metricReaderIntervalMs = 60000L,
    listenerQueueCapacity = 10000,
    executorSpanQueueSize = 8192,
    taskLogSamplingRate = 1.0,
    debugMetricsEnabled = false,
    executorRpcOmitZeros = true
  )

  test("failed tasks are always sampled") {
    val sampler = new AdaptiveTaskSampler(defaultConfig())
    sampler.shouldEmitSpan(0, 0, failed = true, durationMs = 100) shouldBe true
  }

  test("first-N tasks are sampled") {
    val sampler = new AdaptiveTaskSampler(defaultConfig(firstN = 2))

    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe true // task 1
    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe true // task 2
    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe false // task 3 — past first-N
  }

  test("outlier detection triggers for slow tasks") {
    val sampler = new AdaptiveTaskSampler(defaultConfig(firstN = 0))

    // Build up stats with 20 normal tasks (100ms each)
    (1 to 20).foreach { _ =>
      sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100)
    }

    // An extreme outlier should be sampled
    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 10000) shouldBe true
  }

  test("circuit breaker limits total spans per stage") {
    val sampler = new AdaptiveTaskSampler(defaultConfig(firstN = 1000, maxSpansPerStage = 5))

    // First 5 should pass (first-N)
    (1 to 5).foreach { _ =>
      sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe true
    }

    // 6th should be blocked by circuit breaker
    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe false

    // Even failed tasks are blocked once circuit breaker trips
    sampler.shouldEmitSpan(0, 0, failed = true, durationMs = 100) shouldBe false
  }

  test("different stages have independent state") {
    val sampler = new AdaptiveTaskSampler(defaultConfig(firstN = 1))

    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe true // stage 0, task 1
    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe false // stage 0, task 2

    sampler.shouldEmitSpan(1, 0, failed = false, durationMs = 100) shouldBe true // stage 1, task 1 — independent
  }

  test("cleanup removes stage state") {
    val sampler = new AdaptiveTaskSampler(defaultConfig(firstN = 1))

    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe true
    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe false

    sampler.cleanupStage(0, 0)

    // After cleanup, first-N resets
    sampler.shouldEmitSpan(0, 0, failed = false, durationMs = 100) shouldBe true
  }
}
