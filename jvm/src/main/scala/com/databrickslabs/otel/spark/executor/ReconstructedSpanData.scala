package com.databrickslabs.otel.spark.executor

import com.databrickslabs.otel.spark.trace.{SerAttrValue, SerializableSpan}
import io.opentelemetry.api.common.{AttributeKey, Attributes, AttributesBuilder}
import io.opentelemetry.api.trace.{SpanContext, SpanKind, TraceFlags, TraceState}
import io.opentelemetry.sdk.common.{InstrumentationLibraryInfo, InstrumentationScopeInfo}
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.trace.data.{EventData, LinkData, SpanData, StatusData}

import java.util.Collections

/**
 * Implements SpanData from a deserialized SerializableSpan + Resource.
 * Used by DriverSpanReceiver to feed spans into the OTLP exporter.
 */
class ReconstructedSpanData(span: SerializableSpan, resource: Resource) extends SpanData {

  private val spanContext: SpanContext = SpanContext.create(
    span.traceId,
    span.spanId,
    TraceFlags.fromByte(span.traceFlags),
    TraceState.getDefault
  )

  private val parentContext: SpanContext = if (span.parentSpanId != null && span.parentSpanId.nonEmpty) {
    SpanContext.create(
      span.traceId,
      span.parentSpanId,
      TraceFlags.fromByte(span.traceFlags),
      TraceState.getDefault
    )
  } else {
    SpanContext.getInvalid
  }

  override def getSpanContext: SpanContext = spanContext
  override def getParentSpanContext: SpanContext = parentContext
  override def getResource: Resource = resource
  @SuppressWarnings(Array("deprecation"))
  override def getInstrumentationLibraryInfo: InstrumentationLibraryInfo =
    InstrumentationLibraryInfo.create("com.databrickslabs.otel.spark", "0.1.0")
  override def getInstrumentationScopeInfo: InstrumentationScopeInfo =
    InstrumentationScopeInfo.builder("com.databrickslabs.otel.spark").setVersion("0.1.0").build()
  override def getName: String = span.name
  override def getKind: SpanKind = ReconstructedSpanData.safeSpanKind(span.kind)
  override def getStartEpochNanos: Long = span.startEpochNanos
  override def getEndEpochNanos: Long = span.endEpochNanos
  override def getAttributes: Attributes = ReconstructedSpanData.buildAttributes(span.attributes)
  override def getEvents: java.util.List[EventData] = Collections.emptyList()
  override def getLinks: java.util.List[LinkData] = Collections.emptyList()
  override def getStatus: StatusData = {
    val code = ReconstructedSpanData.safeStatusCode(span.statusCode)
    StatusData.create(code, Option(span.statusDescription).getOrElse(""))
  }
  override def hasEnded: Boolean = true
  override def getTotalRecordedEvents: Int = span.totalRecordedEvents
  override def getTotalRecordedLinks: Int = span.totalRecordedLinks
  override def getTotalAttributeCount: Int = span.attributes.size
}

object ReconstructedSpanData {

  /** Safely resolve an enum value from its ordinal, returning a default if out of bounds. */
  private def safeEnumFromOrdinal[T](ordinal: Int, values: Array[T], default: T): T =
    if (ordinal >= 0 && ordinal < values.length) values(ordinal) else default

  private def safeSpanKind(raw: Int): SpanKind =
    safeEnumFromOrdinal(raw, SpanKind.values(), SpanKind.INTERNAL)

  private def safeStatusCode(raw: Int): io.opentelemetry.api.trace.StatusCode =
    safeEnumFromOrdinal(raw, io.opentelemetry.api.trace.StatusCode.values(), io.opentelemetry.api.trace.StatusCode.UNSET)

  def buildAttributes(attrs: Seq[(String, SerAttrValue)]): Attributes = {
    val builder = Attributes.builder()
    attrs.foreach { case (key, value) =>
      value match {
        case SerAttrValue.Str(v)     => builder.put(key, v)
        case SerAttrValue.Lng(v)     => builder.put(key, v)
        case SerAttrValue.Dbl(v)     => builder.put(key, v)
        case SerAttrValue.Bool(v)    => builder.put(key, v)
        case SerAttrValue.StrSeq(v)  => builder.put(key, v: _*)
        case SerAttrValue.LngSeq(v)  => putList(builder, AttributeKey.longArrayKey(key), toJavaList(v, (l: Long) => java.lang.Long.valueOf(l)))
        case SerAttrValue.DblSeq(v)  => putList(builder, AttributeKey.doubleArrayKey(key), toJavaList(v, (d: Double) => java.lang.Double.valueOf(d)))
        case SerAttrValue.BoolSeq(v) => putList(builder, AttributeKey.booleanArrayKey(key), toJavaList(v, (b: Boolean) => java.lang.Boolean.valueOf(b)))
      }
    }
    builder.build()
  }

  private def putList[T](builder: AttributesBuilder, key: AttributeKey[java.util.List[T]], list: java.util.List[T]): Unit = {
    builder.put(key.asInstanceOf[AttributeKey[Any]], list.asInstanceOf[Any])
  }

  private def toJavaList[A, B](seq: Seq[A], f: A => B): java.util.List[B] = {
    val list = new java.util.ArrayList[B](seq.size)
    seq.foreach(a => list.add(f(a)))
    list
  }
}
