package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.auth.AuthHeaderProvider
import com.databrickslabs.otel.spark.testutil.OtlpHttpCollector
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.`export`.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.data.SpanData
import org.apache.spark.SparkConf
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.Collections
import java.util.function.Supplier
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.TimeUnit

class OtelExporterFactorySuite extends AnyFunSuite with Matchers {
  private def wrappedDelegateClassName(exporter: AnyRef): String = {
    val field = exporter.getClass.getDeclaredField("delegate")
    field.setAccessible(true)
    field.get(exporter).getClass.getName
  }

  private def createTestSpan(name: String): SpanData = {
    createTestSpan(name, Attributes.empty())
  }

  private def createTestSpan(name: String, attributes: Attributes): SpanData = {
    val exporter = InMemorySpanExporter.create()
    val provider = SdkTracerProvider.builder()
      .addSpanProcessor(SimpleSpanProcessor.create(exporter))
      .setResource(Resource.create(Attributes.of(AttributeKey.stringKey("service.name"), "test")))
      .build()
    try {
      val tracer = provider.get("test", "0.4.0")
      val builder = tracer.spanBuilder(name)
        .setAttribute("spark.sql.execution.id", 1L)
      Option(attributes.get(AttributeKey.stringKey("databricks.job.run.id")))
        .foreach(builder.setAttribute("databricks.job.run.id", _))
      Option(attributes.get(AttributeKey.stringKey("databricks.job.run.task.id")))
        .foreach(builder.setAttribute("databricks.job.run.task.id", _))
      val span = builder.startSpan()
      span.end()
      exporter.getFinishedSpanItems.get(0)
    } finally {
      provider.shutdown()
    }
  }

  private def headerValue(headers: Map[String, String], key: String): Option[String] =
    headers.collectFirst { case (name, value) if name.equalsIgnoreCase(key) => value }

  test("buildSpanExporter uses unary exporter by default") {
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    val exporter = OtelExporterFactory.buildSpanExporter(config, "http://localhost:4318", auth = None)
    try {
      exporter.getClass.getName should include("ResourceAugmentingSpanExporter")
      wrappedDelegateClassName(exporter) should include("OtlpHttpSpanExporter")
    } finally {
      exporter.shutdown()
    }
  }

  test("resolveConnector infers streaming_grpc when zerobus server endpoint is set") {
    val conf = new SparkConf(false)
      .set(ExporterConfigKeys.ZerobusServerEndpoint, "https://shard.zerobus.us-west-2.cloud.databricks.com")
    val config = ListenerConfig.fromSparkConf(conf)
    config.exporterConnector shouldBe ExporterConnector.StreamingGrpc
  }

  test("resolveConnector defaults to unary when no zerobus endpoint") {
    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    config.exporterConnector shouldBe ExporterConnector.Unary
  }

  test("resolveConnector respects explicit connector even with zerobus endpoint") {
    val conf = new SparkConf(false)
      .set(ExporterConfigKeys.Connector, ExporterConnector.Unary.configValue)
      .set(ExporterConfigKeys.ZerobusServerEndpoint, "https://shard.zerobus.us-west-2.cloud.databricks.com")
    val config = ListenerConfig.fromSparkConf(conf)
    config.exporterConnector shouldBe ExporterConnector.Unary
  }

  test("buildSpanExporter selects zerobus exporter for streaming connector") {
    val conf = new SparkConf(false)
      .set(ExporterConfigKeys.Connector, ExporterConnector.StreamingGrpc.configValue)
      .set(ExporterConfigKeys.ZerobusServerEndpoint, "https://shard.zerobus.us-west-2.cloud.databricks.com")
      .set(ExporterConfigKeys.ZerobusWorkspaceEndpoint, "https://workspace.cloud.databricks.com")
      .set("spark.otel.auth.client.id", "client-id")
      .set("spark.otel.auth.client.secret", "client-secret")
      .set("spark.otel.databricks.traces.table", "cat.sch.traces")
    val config = ListenerConfig.fromSparkConf(conf)
    val exporter = OtelExporterFactory.buildSpanExporter(config, "http://localhost:4318", auth = None)
    try {
      exporter.getClass.getName should include("ResourceAugmentingSpanExporter")
      wrappedDelegateClassName(exporter) should include("OtlpZerobusSpanExporter")
    } finally {
      exporter.shutdown()
    }
  }

  test("resolveUnaryHeaders preserves UC routing header alongside auth headers") {
    val provider = new AuthHeaderProvider {
      override def headers(): java.util.Map[String, String] =
        java.util.Map.of("Authorization", "Bearer token")

      override def validate(): Unit = ()
    }

    val merged = OtelExporterFactory.resolveUnaryHeaders(
      Map(
        "x-custom-header" -> "custom",
        "X-Databricks-UC-Table-Name" -> "cat.sch.logs"
      ),
      provider
    )

    merged("x-custom-header") shouldBe "custom"
    merged("X-Databricks-UC-Table-Name") shouldBe "cat.sch.logs"
    merged("Authorization") shouldBe "Bearer token"
  }

  test("HTTP unary span exporter sends auth and UC routing headers") {
    val collector = new OtlpHttpCollector
    collector.start()

    val conf = new SparkConf(false)
      .set("spark.otel.databricks.traces.table", "cat.sch.traces")
    val config = ListenerConfig.fromSparkConf(conf)
    val provider = new AuthHeaderProvider {
      override def headers(): java.util.Map[String, String] =
        java.util.Map.of("Authorization", "Bearer token-1")

      override def validate(): Unit = ()
    }

    val exporter = OtelExporterFactory.buildSpanExporter(config, collector.endpoint, auth = Some(provider))
    try {
      val result = exporter.`export`(Collections.singletonList(createTestSpan("test.first")))
      result.join(5, TimeUnit.SECONDS)
      result.isSuccess shouldBe true

      headerValue(collector.lastTraceHeaders, "Authorization") shouldBe Some("Bearer token-1")
      headerValue(collector.lastTraceHeaders, "X-Databricks-UC-Table-Name") shouldBe Some("cat.sch.traces")
    } finally {
      exporter.shutdown()
      collector.stop()
    }
  }

  test("HTTP unary span exporter lifts Databricks run ids into exported resource attributes") {
    val collector = new OtlpHttpCollector
    collector.start()

    val config = ListenerConfig.fromSparkConf(new SparkConf(false))
    val exporter = OtelExporterFactory.buildSpanExporter(config, collector.endpoint, auth = None)
    try {
      val span = createTestSpan(
        "test.dynamic.resource",
        Attributes.builder()
          .put("databricks.job.run.id", "parent-run-123")
          .put("databricks.job.run.task.id", "task-run-456")
          .build()
      )

      val result = exporter.`export`(Collections.singletonList(span))
      result.join(5, TimeUnit.SECONDS)
      result.isSuccess shouldBe true

      collector.resourceAttributes.get("databricks.job.run.id") shouldBe Some("parent-run-123")
      collector.resourceAttributes.get("databricks.job.run.task.id") shouldBe Some("task-run-456")
    } finally {
      exporter.shutdown()
      collector.stop()
    }
  }

  test("HTTP unary span exporter refreshes auth headers when tokens rotate") {
    val collector = new OtlpHttpCollector
    collector.start()

    val conf = new SparkConf(false)
      .set("spark.otel.databricks.traces.table", "cat.sch.traces")
    val config = ListenerConfig.fromSparkConf(conf)
    val currentToken = new AtomicReference[String]("token-1")
    val provider = new AuthHeaderProvider {
      override def headers(): java.util.Map[String, String] =
        java.util.Map.of("Authorization", s"Bearer ${currentToken.get()}")

      override def validate(): Unit = ()
    }

    val exporter = OtelExporterFactory.buildSpanExporter(config, collector.endpoint, auth = Some(provider))
    try {
      val first = exporter.`export`(Collections.singletonList(createTestSpan("test.first")))
      first.join(5, TimeUnit.SECONDS)
      first.isSuccess shouldBe true
      headerValue(collector.allTraceHeaders.head, "Authorization") shouldBe Some("Bearer token-1")

      currentToken.set("token-2")

      val second = exporter.`export`(Collections.singletonList(createTestSpan("test.second")))
      second.join(5, TimeUnit.SECONDS)
      second.isSuccess shouldBe true
      headerValue(collector.lastTraceHeaders, "Authorization") shouldBe Some("Bearer token-2")
    } finally {
      exporter.shutdown()
      collector.stop()
    }
  }

  test("HTTP unary span exporter fans out to the secondary OTLP endpoint") {
    val primaryCollector = new OtlpHttpCollector
    val secondaryCollector = new OtlpHttpCollector
    primaryCollector.start()
    secondaryCollector.start()

    val conf = new SparkConf(false)
      .set("spark.otel.databricks.traces.table", "cat.sch.traces")
      .set("spark.otel.exporter.otlp.fanout.endpoint", secondaryCollector.endpoint)
      .set("spark.otel.exporter.otlp.fanout.protocol", "http/protobuf")
      .set("spark.otel.exporter.otlp.fanout.headers", "X-Secondary-Route=fanout")
    val config = ListenerConfig.fromSparkConf(conf)

    val exporter = OtelExporterFactory.buildSpanExporter(config, primaryCollector.endpoint, auth = None)
    try {
      val result = exporter.`export`(Collections.singletonList(createTestSpan("test.fanout")))
      result.join(5, TimeUnit.SECONDS)
      result.isSuccess shouldBe true

      primaryCollector.allTraceHeaders should not be empty
      secondaryCollector.allTraceHeaders should not be empty
      headerValue(primaryCollector.lastTraceHeaders, "X-Databricks-UC-Table-Name") shouldBe Some("cat.sch.traces")
      headerValue(secondaryCollector.lastTraceHeaders, "X-Databricks-UC-Table-Name") shouldBe None
      headerValue(secondaryCollector.lastTraceHeaders, "X-Secondary-Route") shouldBe Some("fanout")
    } finally {
      exporter.shutdown()
      primaryCollector.stop()
      secondaryCollector.stop()
    }
  }
}
