package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.auth.StaticTokenAuthProvider
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.{ByteArrayOutputStream, PrintStream}

class StaticTokenAuthProviderSuite extends AnyFunSuite with Matchers {

  test("headers returns Bearer Authorization header") {
    val provider = new StaticTokenAuthProvider("my-token")
    val headers = provider.headers()
    headers.get("Authorization") shouldBe "Bearer my-token"
    headers.size() shouldBe 1
  }

  test("validate succeeds for non-empty token") {
    val provider = new StaticTokenAuthProvider("valid-token")
    noException should be thrownBy provider.validate()
  }

  test("validate fails for empty token") {
    val provider = new StaticTokenAuthProvider("")
    an[IllegalArgumentException] should be thrownBy provider.validate()
  }

  test("validate fails for null token") {
    val provider = new StaticTokenAuthProvider(null)
    an[IllegalArgumentException] should be thrownBy provider.validate()
  }

  test("ListenerConfig parses authToken from SparkConf") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.auth.token", "my-secret-token")
    val config = ListenerConfig.fromSparkConf(conf)
    config.authToken shouldBe Some("my-secret-token")
  }

  test("ListenerConfig reads OAuth credentials from environment when SparkConf is unset") {
    import org.apache.spark.SparkConf
    val config = ListenerConfig.fromSparkConf(
      new SparkConf(false),
      Map(
        "SPARK_OTEL_AUTH_CLIENT_ID" -> "env-client-id",
        "SPARK_OTEL_AUTH_CLIENT_SECRET" -> "env-client-secret"
      )
    )
    config.authClientId shouldBe Some("env-client-id")
    config.authClientSecret shouldBe Some("env-client-secret")
  }

  test("ListenerConfig SparkConf OAuth credentials take precedence over environment") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false)
      .set("spark.otel.auth.client.id", "spark-client-id")
      .set("spark.otel.auth.client.secret", "spark-client-secret")
    val config = ListenerConfig.fromSparkConf(
      conf,
      Map(
        "SPARK_OTEL_AUTH_CLIENT_ID" -> "env-client-id",
        "SPARK_OTEL_AUTH_CLIENT_SECRET" -> "env-client-secret"
      )
    )
    config.authClientId shouldBe Some("spark-client-id")
    config.authClientSecret shouldBe Some("spark-client-secret")
  }

  test("ListenerConfig authToken is None when not set") {
    import org.apache.spark.SparkConf
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    config.authToken shouldBe None
  }

  test("ListenerConfig parses executorSpansEnabled") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.executor.spans.enabled", "true")
    val config = ListenerConfig.fromSparkConf(conf)
    config.executorSpansEnabled shouldBe true
  }

  test("ListenerConfig executorSpansEnabled defaults to false") {
    import org.apache.spark.SparkConf
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    config.executorSpansEnabled shouldBe false
  }

  test("ListenerConfig exporter connector defaults to unary") {
    import org.apache.spark.SparkConf
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    config.exporterConnector shouldBe ExporterConnector.Unary
  }

  test("ListenerConfig parses streaming connector config") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false)
      .set(ExporterConfigKeys.Connector, ExporterConnector.StreamingGrpc.configValue)
      .set(ExporterConfigKeys.ZerobusServerEndpoint, "https://shard.zerobus.us-west-2.cloud.databricks.com")
      .set(ExporterConfigKeys.ZerobusWorkspaceEndpoint, "https://workspace.cloud.databricks.com")
      .set(ExporterConfigKeys.ZerobusMaxInflight, "2048")
      .set(ExporterConfigKeys.ZerobusRecovery, "false")
    val config = ListenerConfig.fromSparkConf(conf)
    config.exporterConnector shouldBe ExporterConnector.StreamingGrpc
    config.zerobusServerEndpoint shouldBe Some("https://shard.zerobus.us-west-2.cloud.databricks.com")
    config.zerobusWorkspaceEndpoint shouldBe Some("https://workspace.cloud.databricks.com")
    config.zerobusMaxInflight shouldBe 2048
    config.zerobusRecovery shouldBe false
  }

  test("ListenerConfig rejects unknown exporter connector") {
    import org.apache.spark.SparkConf
    val ex = intercept[IllegalArgumentException] {
      ListenerConfig.fromSparkConf(new SparkConf(false).set(ExporterConfigKeys.Connector, "made_up"))
    }
    ex.getMessage should include("Unknown exporter connector")
  }

  test("ListenerConfig parses executor transport from global key") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.executor.transport", "direct")
    val config = ListenerConfig.fromSparkConf(conf)
    config.executorTransport shouldBe "direct"
  }

  test("ListenerConfig defaults log forwarding off for driver_rpc transport") {
    import org.apache.spark.SparkConf
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    config.executorTransport shouldBe "driver_rpc"
    config.logForwardingEnabled shouldBe false
  }

  test("ListenerConfig defaults executor host extended metrics off") {
    import org.apache.spark.SparkConf
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    config.hostExecutorExtendedMetricsEnabled shouldBe false
  }

  test("ListenerConfig defaults detailed disk metrics off") {
    import org.apache.spark.SparkConf
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    config.hostDiskDetailedMetricsEnabled shouldBe false
  }

  test("ListenerConfig parses executor host extended metrics flag") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.host.executor.extended.enabled", "true")
    val config = ListenerConfig.fromSparkConf(conf)
    config.hostExecutorExtendedMetricsEnabled shouldBe true
  }

  test("ListenerConfig parses detailed disk metrics flag") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.host.disk.detailed.enabled", "true")
    val config = ListenerConfig.fromSparkConf(conf)
    config.hostDiskDetailedMetricsEnabled shouldBe true
  }

  test("ListenerConfig defaults shuffle-service process metrics off") {
    import org.apache.spark.SparkConf
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    config.hostShuffleServiceEnabled shouldBe false
    config.hostShuffleServiceDetailedMetricsEnabled shouldBe false
  }

  test("ListenerConfig parses shuffle-service process metric flags") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false)
      .set("spark.otel.host.shuffle.service.enabled", "true")
      .set("spark.otel.host.shuffle.service.detailed.enabled", "true")
    val config = ListenerConfig.fromSparkConf(conf)
    config.hostShuffleServiceEnabled shouldBe true
    config.hostShuffleServiceDetailedMetricsEnabled shouldBe true
  }

  test("ListenerConfig defaults log forwarding off even for direct transport") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.executor.transport", "direct")
    val config = ListenerConfig.fromSparkConf(conf)
    config.logForwardingEnabled shouldBe false
  }

  test("ListenerConfig allows overriding log forwarding for driver_rpc transport") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false)
      .set("spark.otel.executor.transport", "driver_rpc")
      .set("spark.otel.log.forwarding.enabled", "true")
    val config = ListenerConfig.fromSparkConf(conf)
    config.logForwardingEnabled shouldBe true
  }

  test("ListenerConfig allows disabling log forwarding for direct transport") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false)
      .set("spark.otel.executor.transport", "direct")
      .set("spark.otel.log.forwarding.enabled", "false")
    val config = ListenerConfig.fromSparkConf(conf)
    config.logForwardingEnabled shouldBe false
  }

  test("ListenerConfig validates task log sampling rate bounds") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.task.logs.sampling.rate", "1.5")
    val ex = intercept[IllegalArgumentException] {
      ListenerConfig.fromSparkConf(conf)
    }
    ex.getMessage should include("spark.otel.task.logs.sampling.rate must be in [0.0, 1.0]")
  }

  test("ListenerConfig validates task span sampling rate bounds") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.task.sampling.rate", "-0.1")
    val ex = intercept[IllegalArgumentException] {
      ListenerConfig.fromSparkConf(conf)
    }
    ex.getMessage should include("spark.otel.task.sampling.rate must be in [0.0, 1.0]")
  }

  test("ListenerConfig validates positive queue capacities") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.listener.queue.capacity", "0")
    val ex = intercept[IllegalArgumentException] {
      ListenerConfig.fromSparkConf(conf)
    }
    ex.getMessage should include("spark.otel.listener.queue.capacity must be >= 1")
  }

  test("ListenerConfig validates non-negative first-N sampling") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.task.sampling.firstN", "-1")
    val ex = intercept[IllegalArgumentException] {
      ListenerConfig.fromSparkConf(conf)
    }
    ex.getMessage should include("spark.otel.task.sampling.firstN must be >= 0")
  }

  test("ListenerConfig validates zerobus max inflight") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set(ExporterConfigKeys.ZerobusMaxInflight, "0")
    val ex = intercept[IllegalArgumentException] {
      ListenerConfig.fromSparkConf(conf)
    }
    ex.getMessage should include(ExporterConfigKeys.ZerobusMaxInflight)
  }

  test("ListenerConfig accepts partial OAuth config without throwing") {
    // Partial OAuth config (id without secret) should not throw — it emits a logWarning.
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.auth.client.id", "client-id-only")
    val config = ListenerConfig.fromSparkConf(conf)
    config.authClientId shouldBe Some("client-id-only")
    config.authClientSecret shouldBe None
  }

  test("ListenerConfig derives table names from destination shorthand") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.databricks.destination", "my_catalog.otel")
    val config = ListenerConfig.fromSparkConf(conf)
    config.databricksTracesTable shouldBe Some("my_catalog.otel.otel_spans")
    config.databricksLogsTable shouldBe Some("my_catalog.otel.otel_logs")
    config.databricksMetricsTable shouldBe Some("my_catalog.otel.otel_metrics")
  }

  test("ListenerConfig explicit table keys override destination shorthand") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false)
      .set("spark.otel.databricks.destination", "my_catalog.otel")
      .set("spark.otel.databricks.traces.table", "other_catalog.other.custom_spans")
    val config = ListenerConfig.fromSparkConf(conf)
    config.databricksTracesTable shouldBe Some("other_catalog.other.custom_spans")
    config.databricksLogsTable shouldBe Some("my_catalog.otel.otel_logs")
    config.databricksMetricsTable shouldBe Some("my_catalog.otel.otel_metrics")
  }

  test("ListenerConfig rejects malformed destination") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false).set("spark.otel.databricks.destination", "just_catalog")
    val ex = intercept[IllegalArgumentException] {
      ListenerConfig.fromSparkConf(conf)
    }
    ex.getMessage should include("catalog.schema")
  }

  test("ListenerConfig table names are None without destination or explicit keys") {
    import org.apache.spark.SparkConf
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    config.databricksTracesTable shouldBe None
    config.databricksLogsTable shouldBe None
    config.databricksMetricsTable shouldBe None
  }

  test("ListenerConfig filters blank host disk and network list entries") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false)
      .set("spark.otel.host.disk.devices", "sda, ,nvme0n1,,")
      .set("spark.otel.host.net.interfaces", "eth0, ,")
    val config = ListenerConfig.fromSparkConf(conf)
    config.hostDiskDevices shouldBe Some(Seq("sda", "nvme0n1"))
    config.hostNetInterfaces shouldBe Some(Seq("eth0"))
  }

  test("ListenerConfig treats blank host lists as unset") {
    import org.apache.spark.SparkConf
    val conf = new SparkConf(false)
      .set("spark.otel.host.disk.devices", " , ")
      .set("spark.otel.host.net.interfaces", ",,")
    val config = ListenerConfig.fromSparkConf(conf)
    config.hostDiskDevices shouldBe None
    config.hostNetInterfaces shouldBe None
  }
}
