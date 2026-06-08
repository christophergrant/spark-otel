package com.databrickslabs.otel.spark.trace

import io.opentelemetry.api.trace.Span
import io.opentelemetry.context.Context

import java.util.concurrent.ConcurrentHashMap

/**
 * Driver-side registry of stage trace contexts for executor log correlation.
 *
 * Populated by [[com.databrickslabs.otel.spark.OtelEventProcessor]] when stages are
 * submitted, queried by [[com.databrickslabs.otel.spark.OtelLogPlugin]]'s driver
 * `receive()` handler in response to executor RPC requests.
 */
object TraceContextRegistry {

  private val contexts = new ConcurrentHashMap[(Int, Int), String]()

  def register(stageId: Int, attemptId: Int, traceparent: String): Unit =
    contexts.put((stageId, attemptId), traceparent)

  def remove(stageId: Int, attemptId: Int): Unit =
    contexts.remove((stageId, attemptId))

  def get(stageId: Int, attemptId: Int): Option[String] =
    Option(contexts.get((stageId, attemptId)))

  /** Format an OTel Context (containing a stage span) as a W3C traceparent string. */
  def formatTraceparent(context: Context): String = {
    val sc = Span.fromContext(context).getSpanContext
    f"00-${sc.getTraceId}-${sc.getSpanId}-${"%02x".format(sc.getTraceFlags.asByte & 0xff)}"
  }

  /** Visible for testing. */
  private[spark] def clear(): Unit = contexts.clear()
}
