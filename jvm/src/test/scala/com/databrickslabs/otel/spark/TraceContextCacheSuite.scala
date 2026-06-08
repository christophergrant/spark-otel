package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.trace.{TraceContextCache, TraceContextRequest, TraceContextResponse}
import io.opentelemetry.api.trace.Span
import org.apache.spark.api.plugin.PluginContext
import org.apache.spark.SparkConf
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

class TraceContextCacheSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  override def afterEach(): Unit = TraceContextCache.clear()

  /** Minimal PluginContext stub that delegates ask() to a function. */
  private class StubPluginContext(responder: Any => AnyRef) extends PluginContext {
    val askCount = new AtomicInteger(0)
    override def send(message: Any): Unit = {}
    override def ask(message: Any): AnyRef = {
      askCount.incrementAndGet()
      responder(message)
    }
    override def conf(): SparkConf = new SparkConf()
    override def executorID(): String = "test-executor"
    override def hostname(): String = "localhost"
    override def resources(): java.util.Map[String, org.apache.spark.resource.ResourceInformation] =
      java.util.Collections.emptyMap()
    override def metricRegistry(): com.codahale.metrics.MetricRegistry = new com.codahale.metrics.MetricRegistry()
  }

  test("returns None when not initialized") {
    TraceContextCache.getContext(0, 0) shouldBe None
  }

  test("fetches context from driver on cache miss") {
    val traceId = "0af7651916cd43dd8448eb211c80319c"
    val spanId = "b7ad6b7169203331"
    val tp = s"00-$traceId-$spanId-01"

    val ctx = new StubPluginContext(_ => TraceContextResponse(tp))
    TraceContextCache.init(ctx)

    val result = TraceContextCache.getContext(0, 0)
    result shouldBe defined

    val sc = Span.fromContext(result.get).getSpanContext
    sc.getTraceId shouldBe traceId
    sc.getSpanId shouldBe spanId
    sc.isRemote shouldBe true
  }

  test("caches result and does not re-send RPC") {
    val tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    val ctx = new StubPluginContext(_ => TraceContextResponse(tp))
    TraceContextCache.init(ctx)

    TraceContextCache.getContext(0, 0)
    TraceContextCache.getContext(0, 0)

    ctx.askCount.get() shouldBe 1
  }

  test("non-blocking lookup schedules RPC without blocking caller") {
    val tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    val rpcStarted = new CountDownLatch(1)
    val releaseRpc = new CountDownLatch(1)
    val ctx = new StubPluginContext(_ => {
      rpcStarted.countDown()
      releaseRpc.await(5, TimeUnit.SECONDS)
      TraceContextResponse(tp)
    })
    TraceContextCache.init(ctx)

    val startedAt = System.nanoTime()
    TraceContextCache.getContextNonBlocking(0, 0) shouldBe None
    val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt)
    elapsedMs should be < 500L

    rpcStarted.await(2, TimeUnit.SECONDS) shouldBe true
    TraceContextCache.getContextNonBlocking(0, 0) shouldBe None
    ctx.askCount.get() shouldBe 1

    releaseRpc.countDown()
    eventuallyTrue(timeoutMs = 2000) {
      TraceContextCache.getContextNonBlocking(0, 0).isDefined
    }
    ctx.askCount.get() shouldBe 1
  }

  test("caches None when driver returns null traceparent") {
    val ctx = new StubPluginContext(_ => TraceContextResponse(null))
    TraceContextCache.init(ctx)

    TraceContextCache.getContext(0, 0) shouldBe None
    TraceContextCache.getContext(0, 0) shouldBe None

    ctx.askCount.get() shouldBe 1
  }

  test("caches None when RPC throws exception") {
    val ctx = new StubPluginContext(_ => throw new RuntimeException("RPC failed")) {
      override def ask(message: Any): AnyRef = {
        askCount.incrementAndGet()
        throw new RuntimeException("RPC failed")
      }
    }
    TraceContextCache.init(ctx)

    TraceContextCache.getContext(0, 0) shouldBe None
    TraceContextCache.getContext(0, 0) shouldBe None

    ctx.askCount.get() shouldBe 1
  }

  test("different stage keys are cached independently") {
    val tp0 = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01"
    val tp1 = "00-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-2222222222222222-01"
    val ctx = new StubPluginContext({
      case req: TraceContextRequest if req.stageId == 0 => TraceContextResponse(tp0)
      case _: TraceContextRequest => TraceContextResponse(tp1)
      case _ => null
    })
    TraceContextCache.init(ctx)

    val r0 = TraceContextCache.getContext(0, 0)
    val r1 = TraceContextCache.getContext(1, 0)

    Span.fromContext(r0.get).getSpanContext.getTraceId shouldBe "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    Span.fromContext(r1.get).getSpanContext.getTraceId shouldBe "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
  }

  test("evicts oldest entries when cache exceeds max size") {
    TraceContextCache.maxEntries = 2
    val ctx = new StubPluginContext({
      case req: TraceContextRequest =>
        val traceId = f"${req.stageId + 1}%032x"
        val spanId = "1111111111111111"
        TraceContextResponse(s"00-$traceId-$spanId-01")
      case _ => null
    })
    TraceContextCache.init(ctx)

    TraceContextCache.getContext(0, 0) shouldBe defined
    TraceContextCache.getContext(1, 0) shouldBe defined
    TraceContextCache.getContext(2, 0) shouldBe defined // evicts (0,0)
    ctx.askCount.get() shouldBe 3

    TraceContextCache.getContext(0, 0) shouldBe defined // miss after eviction
    ctx.askCount.get() shouldBe 4
  }

  private def eventuallyTrue(timeoutMs: Long)(condition: => Boolean): Unit = {
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)

    def loop(): Boolean =
      condition || {
        Thread.sleep(20)
        System.nanoTime() < deadline && loop()
      }

    loop() shouldBe true
  }
}
