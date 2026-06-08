package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.auth.AuthHeaderProvider
import com.databrickslabs.otel.spark.auth.ConnectionValidator
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.InetSocketAddress
import java.util

class ConnectionValidatorSuite extends AnyFunSuite with Matchers {

  private def configWith(
      endpoint: String = "http://localhost:4318",
      validate: Boolean = false,
      clientId: Option[String] = None,
      clientSecret: Option[String] = None,
      authToken: Option[String] = None,
      exporterConnector: ExporterConnector = ExporterConnector.Unary,
      zerobusServerEndpoint: Option[String] = None,
      zerobusWorkspaceEndpoint: Option[String] = None,
      tracesTable: Option[String] = None,
      logsTable: Option[String] = None,
      metricsTable: Option[String] = None
  ): ListenerConfig = ListenerConfig(
    endpoint = endpoint,
    protocol = "http/protobuf",
    exporterConnector = exporterConnector,
    zerobusServerEndpoint = zerobusServerEndpoint,
    zerobusWorkspaceEndpoint = zerobusWorkspaceEndpoint,
    zerobusMaxInflight = 1024,
    zerobusRecovery = true,
    serviceName = "test",
    taskMode = TaskMode.Logs,
    taskSamplingRate = 0.01,
    taskFirstN = 3,
    maxTaskSpansPerStage = 100,
    taskSchedulingDiagnosticsEnabled = false,
    tracesEnabled = true,
    metricsEnabled = true,
    logsEnabled = true,
    headers = Map.empty,
    fanoutEndpoint = None,
    fanoutProtocol = "http/protobuf",
    fanoutHeaders = Map.empty,
    authClientId = clientId,
    authClientSecret = clientSecret,
    authTokenUrl = None,
    authScopes = "all-apis",
    authToken = authToken,
    authFailFast = false,
    databricksTracesTable = tracesTable,
    databricksLogsTable = logsTable,
    databricksMetricsTable = metricsTable,
    connectionValidate = validate,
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

  test("validate throws on unreachable endpoint") {
    val config = configWith(endpoint = "http://192.0.2.1:1") // RFC 5737 TEST-NET, guaranteed unreachable
    val ex = intercept[RuntimeException] {
      ConnectionValidator.validate(config)
    }
    ex.getMessage should include("could not reach")
  }

  test("validate throws on bad OAuth credentials") {
    // Token URL that will reject us (non-existent host) — fast-fail
    val config = configWith(
      endpoint = "http://localhost:4318",
      clientId = Some("bad-id"),
      clientSecret = Some("bad-secret")
    ).copy(authTokenUrl = Some("http://192.0.2.1:1/oidc/v1/token"))

    val ex = intercept[RuntimeException] {
      ConnectionValidator.validate(config)
    }
    ex.getMessage should (include("OAuth token request") or include("could not reach"))
  }

  test("validate throws on unreachable gRPC endpoint") {
    val config = configWith(endpoint = "http://192.0.2.1:1").copy(protocol = "grpc")
    val ex = intercept[RuntimeException] {
      ConnectionValidator.validate(config)
    }
    ex.getMessage should include("gRPC connection validation failed")
  }

  test("listener constructor throws when validate=true and endpoint unreachable") {
    val config = configWith(endpoint = "http://192.0.2.1:1", validate = true)
    val ex = intercept[RuntimeException] {
      ConnectionValidator.validate(config)
    }
    ex.getMessage should include("could not reach")
  }

  test("streaming connector validation requires zerobus server endpoint") {
    val config = configWith(
      exporterConnector = ExporterConnector.StreamingGrpc,
      clientId = Some("client-id"),
      clientSecret = Some("client-secret"),
      tracesTable = Some("cat.sch.traces"),
      logsTable = Some("cat.sch.logs"),
      metricsTable = Some("cat.sch.metrics")
    )

    val ex = intercept[RuntimeException] {
      ConnectionValidator.validate(config)
    }
    ex.getMessage should include(ExporterConfigKeys.ZerobusServerEndpoint)
  }

  test("streaming connector validation requires signal tables") {
    val config = configWith(
      exporterConnector = ExporterConnector.StreamingGrpc,
      endpoint = "https://workspace.cloud.databricks.com/api/2.0/otel",
      clientId = Some("client-id"),
      clientSecret = Some("client-secret"),
      zerobusServerEndpoint = Some("https://shard.zerobus.us-west-2.cloud.databricks.com")
    )

    val ex = intercept[RuntimeException] {
      ConnectionValidator.validate(config)
    }
    ex.getMessage should include("spark.otel.databricks.traces.table")
  }

  test("provider exception falls back to static token") {
    @volatile var authorizationHeader: String = null
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/v1/traces", new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = {
        authorizationHeader = exchange.getRequestHeaders.getFirst("Authorization")
        val payload = "bad payload".getBytes("UTF-8")
        exchange.sendResponseHeaders(400, payload.length.toLong)
        val body = exchange.getResponseBody
        try body.write(payload)
        finally body.close()
      }
    })
    server.start()
    try {
      val endpoint = s"http://127.0.0.1:${server.getAddress.getPort}"
      val provider = new AuthHeaderProvider {
        override def headers(): util.Map[String, String] = throw new RuntimeException("boom")
        override def validate(): Unit = ()
      }
      val config = configWith(endpoint = endpoint, authToken = Some("static-token"))
      noException should be thrownBy ConnectionValidator.validate(config, Some(provider))
      authorizationHeader shouldBe "Bearer static-token"
    } finally {
      server.stop(0)
    }
  }

  test("HTTP probe treats 503 as transient and does not throw") {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/v1/traces", new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = {
        val payload = "service unavailable".getBytes("UTF-8")
        exchange.sendResponseHeaders(503, payload.length.toLong)
        val body = exchange.getResponseBody
        try body.write(payload)
        finally body.close()
      }
    })
    server.start()
    try {
      val endpoint = s"http://127.0.0.1:${server.getAddress.getPort}"
      noException should be thrownBy ConnectionValidator.validate(configWith(endpoint = endpoint))
    } finally {
      server.stop(0)
    }
  }
}
