package org.apache.spark.metrics.sink

import com.databrickslabs.otel.spark.metrics.{CodahaleOtelReporter, OtelHolder}
import com.codahale.metrics.MetricRegistry

import java.util.Properties
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.LockSupport

/**
 * Spark Sink that bridges Codahale metrics to OTel.
 *
 * Must be in `org.apache.spark` for `private[spark]` access to the Sink trait.
 * Constructor signature `(Properties, MetricRegistry)` is required by Spark's
 * reflective Sink instantiation.
 *
 * Activation via Spark config:
 * {{{
 * spark.metrics.conf.*.sink.otel.class=org.apache.spark.metrics.sink.OtelCodahaleSink
 * spark.metrics.conf.*.sink.otel.period=10
 * spark.metrics.conf.*.sink.otel.unit=seconds
 * }}}
 */
class OtelCodahaleSink(properties: Properties, registry: MetricRegistry) extends Sink {

  private val pollPeriod: Int = Option(properties.getProperty("period")).map(_.toInt).getOrElse(10)
  private val pollUnit: TimeUnit = Option(properties.getProperty("unit"))
    .map(s => TimeUnit.valueOf(s.toUpperCase))
    .getOrElse(TimeUnit.SECONDS)

  @volatile private var reporter: CodahaleOtelReporter = _
  @volatile private var started = false

  override def start(): Unit = {
    // Meter may not be available yet (MetricsSystem starts before onApplicationStart).
    // Try now, and if not available, schedule a single delayed retry.
    if (!tryStart()) {
      val retryThread = new Thread("otel-codahale-sink-retry") {
        override def run(): Unit = {
          LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(5))
          if (!Thread.currentThread().isInterrupted) {
            tryStart()
          }
        }
      }
      retryThread.setDaemon(true)
      retryThread.start()
    }
  }

  private def tryStart(): Boolean = {
    OtelHolder.getMeter() match {
      case Some(meter) =>
        reporter = CodahaleOtelReporter.create(registry, meter)
        reporter.start(pollPeriod.toLong, pollUnit)
        started = true
        true
      case None =>
        false
    }
  }

  override def stop(): Unit = {
    if (reporter != null) {
      reporter.report() // final flush
      reporter.stop()
    }
  }

  override def report(): Unit = {
    if (reporter != null) reporter.report()
  }
}
