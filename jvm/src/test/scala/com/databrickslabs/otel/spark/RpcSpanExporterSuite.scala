package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.executor.{ReconstructedSpanData, RpcSpanExporter}
import com.databrickslabs.otel.spark.trace.{SerAttrValue, SerializableSpan, SpanBatchMessage}
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.api.trace._
import io.opentelemetry.sdk.common.InstrumentationScopeInfo
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.`export`.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.data.SpanData
import org.apache.spark.api.plugin.PluginContext
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util
import scala.collection.mutable
import scala.jdk.CollectionConverters._

class RpcSpanExporterSuite extends AnyFunSuite with Matchers {

  private class MockPluginContext extends PluginContext {
    val sentMessages: mutable.Buffer[Any] = mutable.Buffer.empty
    var throwOnSend: Boolean = false

    override def send(message: AnyRef): Unit = {
      if (throwOnSend) throw new RuntimeException("RPC failed")
      sentMessages += message
    }

    override def conf(): org.apache.spark.SparkConf = new org.apache.spark.SparkConf()
    override def executorID(): String = "mock-exec"
    override def ask(message: AnyRef): AnyRef = null
    override def metricRegistry(): com.codahale.metrics.MetricRegistry = null
    override def hostname(): String = "localhost"
    override def resources(): java.util.Map[String, org.apache.spark.resource.ResourceInformation] =
      java.util.Collections.emptyMap()
  }

  private def createTestSpan(): SpanData = {
    val exporter = InMemorySpanExporter.create()
    val provider = SdkTracerProvider.builder()
      .addSpanProcessor(SimpleSpanProcessor.create(exporter))
      .setResource(Resource.create(Attributes.of(AttributeKey.stringKey("service.name"), "test")))
      .build()
    val tracer = provider.get("test", "0.2.0")

    val span = tracer.spanBuilder("test.span")
      .setAttribute("str.attr", "hello")
      .setAttribute("long.attr", 42L)
      .setAttribute("double.attr", 3.14)
      .setAttribute("bool.attr", true)
      .startSpan()
    span.end()

    val spans = exporter.getFinishedSpanItems.asScala
    spans should have size 1
    spans.head
  }

  test("export sends SpanBatchMessage via ctx.send") {
    val ctx = new MockPluginContext()
    val exporter = new RpcSpanExporter(ctx, "exec-1")
    val spanData = createTestSpan()

    val result = exporter.`export`(java.util.Collections.singletonList(spanData))
    result.isSuccess shouldBe true

    ctx.sentMessages should have size 1
    val msg = ctx.sentMessages.head.asInstanceOf[SpanBatchMessage]
    msg.executorId shouldBe "exec-1"
    msg.spans should have size 1
    msg.droppedCount shouldBe 0L

    val ser = msg.spans.head
    ser.traceId shouldBe spanData.getSpanContext.getTraceId
    ser.spanId shouldBe spanData.getSpanContext.getSpanId
    ser.name shouldBe "test.span"
  }

  test("export increments drop counter on send failure") {
    val ctx = new MockPluginContext()
    ctx.throwOnSend = true
    val exporter = new RpcSpanExporter(ctx, "exec-1")
    val spanData = createTestSpan()

    val result = exporter.`export`(java.util.Collections.singletonList(spanData))
    result.isSuccess shouldBe false

    // Next successful send should report dropped count
    ctx.throwOnSend = false
    exporter.`export`(java.util.Collections.singletonList(spanData))
    val msg = ctx.sentMessages.head.asInstanceOf[SpanBatchMessage]
    msg.droppedCount shouldBe 1L
  }

  test("attribute type preservation through round-trip") {
    val ctx = new MockPluginContext()
    val exporter = new RpcSpanExporter(ctx, "exec-1")
    val spanData = createTestSpan()

    exporter.`export`(java.util.Collections.singletonList(spanData))
    val msg = ctx.sentMessages.head.asInstanceOf[SpanBatchMessage]
    val ser = msg.spans.head

    // Reconstruct and verify
    val resource = Resource.create(Attributes.of(AttributeKey.stringKey("service.name"), "test"))
    val reconstructed = new ReconstructedSpanData(ser, resource)

    reconstructed.getSpanContext.getTraceId shouldBe spanData.getSpanContext.getTraceId
    reconstructed.getSpanContext.getSpanId shouldBe spanData.getSpanContext.getSpanId
    reconstructed.getName shouldBe "test.span"
    reconstructed.getStartEpochNanos shouldBe spanData.getStartEpochNanos
    reconstructed.getEndEpochNanos shouldBe spanData.getEndEpochNanos
    reconstructed.getStatus.getStatusCode shouldBe spanData.getStatus.getStatusCode

    val attrs = reconstructed.getAttributes
    attrs.get(AttributeKey.stringKey("str.attr")) shouldBe "hello"
    attrs.get(AttributeKey.longKey("long.attr")) shouldBe 42L
    attrs.get(AttributeKey.doubleKey("double.attr")) shouldBe 3.14
    attrs.get(AttributeKey.booleanKey("bool.attr")) shouldBe true
  }
}
