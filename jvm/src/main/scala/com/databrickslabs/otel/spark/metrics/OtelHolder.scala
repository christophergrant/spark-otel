package com.databrickslabs.otel.spark.metrics

import io.opentelemetry.api.logs.Logger
import io.opentelemetry.api.metrics.Meter
import io.opentelemetry.context.Context

import java.util.concurrent.atomic.AtomicReference

/**
 * Thread-safe singleton to share OTel SDK components with subsystems that
 * initialize before [[com.databrickslabs.otel.spark.OtelEventProcessor]]:
 *   - [[OtelCodahaleSink]] needs the Meter
 *   - [[com.databrickslabs.otel.spark.OtelStreamingQueryListener]] needs Logger + Meter
 *
 * Set by OtelEventProcessor.onApplicationStart, cleared on app end / shutdown.
 */
object OtelHolder {
  case class Components(
      logger: Logger,
      meter: Meter,
      sqlContextLookup: Long => Option[Context] = _ => None
  )

  private val ref = new AtomicReference[Components](null)

  def set(logger: Logger, meter: Meter): Unit =
    set(logger, meter, _ => None)

  def set(logger: Logger, meter: Meter, sqlContextLookup: Long => Option[Context]): Unit =
    ref.set(Components(logger, meter, sqlContextLookup))

  def get(): Option[Components] = Option(ref.get())
  def getMeter(): Option[Meter] = Option(ref.get()).map(_.meter)
  def getSqlContext(executionId: Long): Option[Context] =
    Option(ref.get()).flatMap(_.sqlContextLookup(executionId))
  def clear(): Unit = ref.set(null)
}
