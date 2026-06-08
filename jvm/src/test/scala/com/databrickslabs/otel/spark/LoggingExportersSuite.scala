package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.LoggingExporters
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.`export`.SpanExporter
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util
import java.util.concurrent.atomic.AtomicInteger

class LoggingExportersSuite extends AnyFunSuite with Matchers {

  /** A SpanExporter that can be configured to succeed or fail. */
  private class FakeSpanExporter(succeed: Boolean = true) extends SpanExporter {
    val exportCalls = new AtomicInteger(0)
    val flushCalls = new AtomicInteger(0)
    val shutdownCalls = new AtomicInteger(0)

    override def `export`(spans: util.Collection[SpanData]): CompletableResultCode = {
      exportCalls.incrementAndGet()
      if (succeed) CompletableResultCode.ofSuccess() else CompletableResultCode.ofFailure()
    }
    override def flush(): CompletableResultCode = {
      flushCalls.incrementAndGet()
      CompletableResultCode.ofSuccess()
    }
    override def shutdown(): CompletableResultCode = {
      shutdownCalls.incrementAndGet()
      CompletableResultCode.ofSuccess()
    }
  }

  private class ThrowingSpanExporter extends SpanExporter {
    override def `export`(spans: util.Collection[SpanData]): CompletableResultCode =
      throw new RuntimeException("boom")

    override def flush(): CompletableResultCode = CompletableResultCode.ofSuccess()
    override def shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()
  }

  test("successful export delegates to underlying exporter") {
    val delegate = new FakeSpanExporter(succeed = true)
    val wrapper = new LoggingExporters.Spans(delegate)
    val result = wrapper.`export`(util.Collections.emptyList())
    result.isSuccess shouldBe true
    delegate.exportCalls.get() shouldBe 1
  }

  test("failed export does not throw") {
    val delegate = new FakeSpanExporter(succeed = false)
    val wrapper = new LoggingExporters.Spans(delegate)
    val result = wrapper.`export`(util.Collections.emptyList())
    result.isSuccess shouldBe false
    delegate.exportCalls.get() shouldBe 1
  }

  test("flush delegates to underlying exporter") {
    val delegate = new FakeSpanExporter()
    val wrapper = new LoggingExporters.Spans(delegate)
    wrapper.flush()
    delegate.flushCalls.get() shouldBe 1
  }

  test("shutdown delegates to underlying exporter") {
    val delegate = new FakeSpanExporter()
    val wrapper = new LoggingExporters.Spans(delegate)
    wrapper.shutdown()
    delegate.shutdownCalls.get() shouldBe 1
  }

  test("null debugMetrics does not cause NPE on success") {
    val delegate = new FakeSpanExporter(succeed = true)
    val wrapper = new LoggingExporters.Spans(delegate, null)
    noException should be thrownBy {
      wrapper.`export`(util.Collections.emptyList())
    }
  }

  test("null debugMetrics does not cause NPE on failure") {
    val delegate = new FakeSpanExporter(succeed = false)
    val wrapper = new LoggingExporters.Spans(delegate, null)
    noException should be thrownBy {
      wrapper.`export`(util.Collections.emptyList())
    }
  }

  test("synchronous exporter exceptions are converted into failed results") {
    val wrapper = new LoggingExporters.Spans(new ThrowingSpanExporter)
    val result = wrapper.`export`(util.Collections.emptyList())
    result.isSuccess shouldBe false
  }
}
