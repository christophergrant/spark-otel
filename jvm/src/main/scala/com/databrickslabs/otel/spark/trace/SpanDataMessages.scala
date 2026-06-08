package com.databrickslabs.otel.spark.trace

/** Serializable RPC messages for executor→driver span data transport. */

sealed trait SerAttrValue extends Serializable
object SerAttrValue {
  case class Str(v: String) extends SerAttrValue
  case class Lng(v: Long) extends SerAttrValue
  case class Dbl(v: Double) extends SerAttrValue
  case class Bool(v: Boolean) extends SerAttrValue
  case class StrSeq(v: Seq[String]) extends SerAttrValue
  case class LngSeq(v: Seq[Long]) extends SerAttrValue
  case class DblSeq(v: Seq[Double]) extends SerAttrValue
  case class BoolSeq(v: Seq[Boolean]) extends SerAttrValue
}

case class SerializableSpan(
    traceId: String,
    spanId: String,
    parentSpanId: String,
    traceFlags: Byte,
    name: String,
    kind: Int,
    statusCode: Int,
    statusDescription: String,
    startEpochNanos: Long,
    endEpochNanos: Long,
    attributes: Seq[(String, SerAttrValue)],
    totalRecordedEvents: Int,
    totalRecordedLinks: Int
) extends Serializable

case class SpanBatchMessage(
    executorId: String,
    spans: Seq[SerializableSpan],
    droppedCount: Long
) extends Serializable
