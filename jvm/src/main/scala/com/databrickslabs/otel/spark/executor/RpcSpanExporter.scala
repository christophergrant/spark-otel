package com.databrickslabs.otel.spark.executor

import com.databrickslabs.otel.spark.metrics.DebugMetricsRegistry
import com.databrickslabs.otel.spark.trace.{SerAttrValue, SerializableSpan, SpanBatchMessage}
import io.opentelemetry.api.common.AttributeType
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.`export`.SpanExporter
import org.apache.spark.api.plugin.PluginContext
import org.apache.spark.internal.Logging

import java.util
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._

/**
 * SpanExporter that sends span batches to the driver via Spark's plugin RPC
 * instead of making direct HTTP connections.
 */
class RpcSpanExporter(ctx: PluginContext, executorId: String, debugMetrics: DebugMetricsRegistry = null) extends SpanExporter with Logging {

  private val dropped = new AtomicLong(0)
  private val lastWarnLog = new AtomicLong(0L)
  private val WarnRateLimitMs = 60000L

  override def `export`(spans: util.Collection[SpanData]): CompletableResultCode = {
    val serialized = spans.asScala.map(toSerializable).toSeq
    if (debugMetrics != null) {
      debugMetrics.rpcSpansCount.add(serialized.size.toLong)
      debugMetrics.rpcSpansBytes.add(estimateBatchBytes(serialized))
    }
    try {
      ctx.send(SpanBatchMessage(executorId, serialized, dropped.get()))
      CompletableResultCode.ofSuccess()
    } catch {
      case e: Exception =>
        val count = serialized.size.toLong
        dropped.addAndGet(count)
        if (debugMetrics != null) debugMetrics.rpcSpansDropped.add(count)
        val now = System.currentTimeMillis()
        val prev = lastWarnLog.get()
        if (now - prev > WarnRateLimitMs && lastWarnLog.compareAndSet(prev, now)) {
          logWarning(s"RpcSpanExporter: send failed (${dropped.get()} total dropped): ${e.getMessage}")
        }
        CompletableResultCode.ofFailure()
    }
  }

  private[executor] def toSerializable(sd: SpanData): SerializableSpan = {
    val attrs = new scala.collection.mutable.ArrayBuffer[(String, SerAttrValue)]()

    sd.getAttributes.forEach { (key, value) =>
      val sv: SerAttrValue = key.getType match {
        case AttributeType.STRING =>
          SerAttrValue.Str(value.asInstanceOf[String])
        case AttributeType.LONG =>
          SerAttrValue.Lng(value.asInstanceOf[java.lang.Long].longValue())
        case AttributeType.DOUBLE =>
          SerAttrValue.Dbl(value.asInstanceOf[java.lang.Double].doubleValue())
        case AttributeType.BOOLEAN =>
          SerAttrValue.Bool(value.asInstanceOf[java.lang.Boolean].booleanValue())
        case AttributeType.STRING_ARRAY =>
          SerAttrValue.StrSeq(value.asInstanceOf[java.util.List[String]].asScala.toSeq)
        case AttributeType.LONG_ARRAY =>
          SerAttrValue.LngSeq(value.asInstanceOf[java.util.List[java.lang.Long]].asScala.map(_.longValue()).toSeq)
        case AttributeType.DOUBLE_ARRAY =>
          SerAttrValue.DblSeq(value.asInstanceOf[java.util.List[java.lang.Double]].asScala.map(_.doubleValue()).toSeq)
        case AttributeType.BOOLEAN_ARRAY =>
          SerAttrValue.BoolSeq(value.asInstanceOf[java.util.List[java.lang.Boolean]].asScala.map(_.booleanValue()).toSeq)
        case _ =>
          // Future-proof against new attribute types in OTel APIs.
          SerAttrValue.Str(String.valueOf(value))
      }
      attrs += ((key.getKey, sv))
    }

    SerializableSpan(
      traceId = sd.getSpanContext.getTraceId,
      spanId = sd.getSpanContext.getSpanId,
      parentSpanId = if (sd.getParentSpanContext.isValid) sd.getParentSpanContext.getSpanId else "",
      traceFlags = sd.getSpanContext.getTraceFlags.asByte(),
      name = sd.getName,
      kind = sd.getKind.ordinal(),
      statusCode = sd.getStatus.getStatusCode.ordinal(),
      statusDescription = sd.getStatus.getDescription,
      startEpochNanos = sd.getStartEpochNanos,
      endEpochNanos = sd.getEndEpochNanos,
      attributes = attrs.toSeq,
      totalRecordedEvents = sd.getTotalRecordedEvents,
      totalRecordedLinks = sd.getTotalRecordedLinks
    )
  }

  override def flush(): CompletableResultCode = CompletableResultCode.ofSuccess()
  override def shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()

  private def estimateBatchBytes(spans: Seq[SerializableSpan]): Long = {
    // Lightweight approximation to avoid expensive duplicate Java serialization.
    spans.foldLeft(16L)((acc, span) => acc + estimateSpanBytes(span))
  }

  private def estimateSpanBytes(span: SerializableSpan): Long = {
    var size = 96L // object + primitive fields
    size += stringBytes(span.traceId)
    size += stringBytes(span.spanId)
    size += stringBytes(span.parentSpanId)
    size += stringBytes(span.name)
    size += stringBytes(span.statusDescription)
    span.attributes.foreach { case (k, v) =>
      size += 16 + stringBytes(k) + estimateAttrBytes(v)
    }
    size
  }

  private def estimateAttrBytes(v: SerAttrValue): Long = v match {
    case SerAttrValue.Str(s) => 16 + stringBytes(s)
    case SerAttrValue.Lng(_) => 16
    case SerAttrValue.Dbl(_) => 16
    case SerAttrValue.Bool(_) => 8
    case SerAttrValue.StrSeq(xs) => 16 + xs.foldLeft(0L)((acc, s) => acc + stringBytes(s))
    case SerAttrValue.LngSeq(xs) => 16 + xs.size.toLong * 8L
    case SerAttrValue.DblSeq(xs) => 16 + xs.size.toLong * 8L
    case SerAttrValue.BoolSeq(xs) => 16 + xs.size.toLong
  }

  private def stringBytes(s: String): Long = if (s == null) 0L else s.length.toLong * 2L
}
