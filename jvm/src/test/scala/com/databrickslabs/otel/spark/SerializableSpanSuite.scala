package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.executor.ReconstructedSpanData
import com.databrickslabs.otel.spark.trace.{SerAttrValue, SerializableSpan, SpanBatchMessage}
import io.opentelemetry.api.trace.{SpanKind, StatusCode}
import io.opentelemetry.sdk.resources.Resource
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}

class SerializableSpanSuite extends AnyFunSuite with Matchers {

  private def roundTrip[T <: Serializable](obj: T): T = {
    val baos = new ByteArrayOutputStream()
    val oos = new ObjectOutputStream(baos)
    oos.writeObject(obj)
    oos.close()
    val bais = new ByteArrayInputStream(baos.toByteArray)
    val ois = new ObjectInputStream(bais)
    ois.readObject().asInstanceOf[T]
  }

  private def makeSpan(
      attrs: Seq[(String, SerAttrValue)] = Seq.empty,
      statusDescription: String = ""
  ): SerializableSpan = SerializableSpan(
    traceId = "0af7651916cd43dd8448eb211c80319c",
    spanId = "b7ad6b7169203331",
    parentSpanId = "00f067aa0ba902b7",
    traceFlags = 1.toByte,
    name = "spark.task",
    kind = 0,
    statusCode = 1,
    statusDescription = statusDescription,
    startEpochNanos = 1000000000L,
    endEpochNanos = 2000000000L,
    attributes = attrs,
    totalRecordedEvents = 0,
    totalRecordedLinks = 0
  )

  test("SpanBatchMessage round-trips through Java serialization") {
    val span = makeSpan(attrs = Seq(
      "key1" -> SerAttrValue.Str("value1"),
      "key2" -> SerAttrValue.Lng(42L)
    ))
    val msg = SpanBatchMessage("exec-1", Seq(span), droppedCount = 5L)
    val result = roundTrip(msg)

    result.executorId shouldBe "exec-1"
    result.droppedCount shouldBe 5L
    result.spans should have size 1
    result.spans.head.traceId shouldBe span.traceId
    result.spans.head.spanId shouldBe span.spanId
    result.spans.head.name shouldBe "spark.task"
    result.spans.head.attributes should have size 2
  }

  test("all 8 attribute types survive round-trip") {
    val attrs = Seq(
      "str" -> SerAttrValue.Str("hello"),
      "lng" -> SerAttrValue.Lng(123L),
      "dbl" -> SerAttrValue.Dbl(3.14),
      "bool" -> SerAttrValue.Bool(true),
      "strSeq" -> SerAttrValue.StrSeq(Seq("a", "b")),
      "lngSeq" -> SerAttrValue.LngSeq(Seq(1L, 2L, 3L)),
      "dblSeq" -> SerAttrValue.DblSeq(Seq(1.1, 2.2)),
      "boolSeq" -> SerAttrValue.BoolSeq(Seq(true, false))
    )
    val msg = SpanBatchMessage("exec-2", Seq(makeSpan(attrs = attrs)), 0L)
    val result = roundTrip(msg)
    val rAttrs = result.spans.head.attributes

    rAttrs.find(_._1 == "str").get._2 shouldBe SerAttrValue.Str("hello")
    rAttrs.find(_._1 == "lng").get._2 shouldBe SerAttrValue.Lng(123L)
    rAttrs.find(_._1 == "dbl").get._2 shouldBe SerAttrValue.Dbl(3.14)
    rAttrs.find(_._1 == "bool").get._2 shouldBe SerAttrValue.Bool(true)
    rAttrs.find(_._1 == "strSeq").get._2 shouldBe SerAttrValue.StrSeq(Seq("a", "b"))
    rAttrs.find(_._1 == "lngSeq").get._2 shouldBe SerAttrValue.LngSeq(Seq(1L, 2L, 3L))
    rAttrs.find(_._1 == "dblSeq").get._2 shouldBe SerAttrValue.DblSeq(Seq(1.1, 2.2))
    rAttrs.find(_._1 == "boolSeq").get._2 shouldBe SerAttrValue.BoolSeq(Seq(true, false))
  }

  test("null statusDescription round-trips") {
    val span = makeSpan(statusDescription = null)
    val msg = SpanBatchMessage("exec-1", Seq(span), 0L)
    val result = roundTrip(msg)
    result.spans.head.statusDescription shouldBe null
  }

  test("empty attributes round-trip") {
    val span = makeSpan(attrs = Seq.empty)
    val msg = SpanBatchMessage("exec-1", Seq(span), 0L)
    val result = roundTrip(msg)
    result.spans.head.attributes shouldBe empty
  }

  test("large attribute value round-trips") {
    val largeVal = "x" * 8192
    val span = makeSpan(attrs = Seq("big" -> SerAttrValue.Str(largeVal)))
    val msg = SpanBatchMessage("exec-1", Seq(span), 0L)
    val result = roundTrip(msg)
    result.spans.head.attributes.head._2 shouldBe SerAttrValue.Str(largeVal)
  }

  test("reconstructed span falls back for out-of-range kind/statusCode") {
    val badSpan = makeSpan().copy(kind = 9999, statusCode = 9999)
    val reconstructed = new ReconstructedSpanData(badSpan, Resource.empty())
    reconstructed.getKind shouldBe SpanKind.INTERNAL
    reconstructed.getStatus.getStatusCode shouldBe StatusCode.UNSET
  }
}
