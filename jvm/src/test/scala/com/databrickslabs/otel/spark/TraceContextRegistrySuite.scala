package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import com.databrickslabs.otel.spark.trace.{SpanManager, TraceContextRegistry}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class TraceContextRegistrySuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  override def afterEach(): Unit = TraceContextRegistry.clear()

  test("register and get returns the traceparent") {
    TraceContextRegistry.register(0, 0, "00-aaa-bbb-01")
    TraceContextRegistry.get(0, 0) shouldBe Some("00-aaa-bbb-01")
  }

  test("get returns None for unregistered stage") {
    TraceContextRegistry.get(99, 0) shouldBe None
  }

  test("remove clears the entry") {
    TraceContextRegistry.register(1, 0, "00-aaa-bbb-01")
    TraceContextRegistry.remove(1, 0)
    TraceContextRegistry.get(1, 0) shouldBe None
  }

  test("different attempts are independent") {
    TraceContextRegistry.register(0, 0, "tp-attempt-0")
    TraceContextRegistry.register(0, 1, "tp-attempt-1")
    TraceContextRegistry.get(0, 0) shouldBe Some("tp-attempt-0")
    TraceContextRegistry.get(0, 1) shouldBe Some("tp-attempt-1")
  }

  test("formatTraceparent produces valid W3C string") {
    val otel = new InMemoryOtel
    val sm = new SpanManager(otel.setup.tracer)
    sm.startJobSpan(0, None, Seq(0))
    sm.startStageSpan(0, 0, "s0", 1)

    val ctx = sm.getStageContext(0, 0).get
    val tp = TraceContextRegistry.formatTraceparent(ctx)
    tp should startWith("00-")
    tp.split("-") should have length 4
    tp.split("-")(1) should have length 32
    tp.split("-")(2) should have length 16
    tp.split("-")(3) should have length 2

    sm.endStageSpan(0, 0, succeeded = true, None)
    sm.endJobSpan(0, succeeded = true)
  }
}
