package com.databrickslabs.otel.spark.metrics

import com.codahale.metrics._
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.{DoubleGauge, DoubleHistogram, LongCounter, Meter}

import java.util.SortedMap
import java.util.concurrent.{ConcurrentHashMap, TimeUnit}
import scala.jdk.CollectionConverters._

/**
 * Extends Codahale's ScheduledReporter to bridge Spark's internal metrics to OTel.
 *
 * On each report() tick, iterates all Codahale metrics and records them as OTel instruments.
 * Names are prefixed with "spark.codahale." to distinguish from listener-derived metrics.
 * Counter/Meter deltas are computed since Codahale counters are monotonic totals.
 */
class CodahaleOtelReporter private (
    registry: MetricRegistry,
    meter: Meter
) extends ScheduledReporter(
  registry,
  "otel-codahale-reporter",
  MetricFilter.ALL,
  TimeUnit.SECONDS,
  TimeUnit.MILLISECONDS
) {

  private val Prefix = "spark.codahale."

  // OTel instrument names: [A-Za-z][A-Za-z0-9._/-]*, max 255 chars.
  // Spark registers Codahale metrics with app-id prefixes like:
  //   "local-1234567890.driver.DAGScheduler.stage.failedStages"
  //   "app-20260301-0001.driver.BlockManager.memory.maxMem_MB"
  // Strip everything before "driver." or "executor." to normalize across runs.
  private val SourcePattern = """^.*?\b(driver|executor)\.""".r

  private def sanitizeName(raw: String): String = {
    val stripped = SourcePattern.replaceFirstIn(raw, "$1.")
    val sanitized = (Prefix + stripped)
      .replaceAll("[^A-Za-z0-9._/-]", "_")
      .take(255)
    if (sanitized.nonEmpty && sanitized.head.isLetter) sanitized
    else "spark.codahale._" + sanitized
  }

  // Cached OTel instrument instances
  private val gauges = new ConcurrentHashMap[String, DoubleGauge]()
  private val counters = new ConcurrentHashMap[String, LongCounter]()
  private val histograms = new ConcurrentHashMap[String, DoubleHistogram]()

  // Previous counter/meter values for delta computation
  private val prevCounterValues = new ConcurrentHashMap[String, Long]()

  override def report(
      codahaleGauges: SortedMap[String, Gauge[_]],
      codahaleCounters: SortedMap[String, Counter],
      codahaleHistograms: SortedMap[String, Histogram],
      codahaleMeters: SortedMap[String, com.codahale.metrics.Meter],
      codahaleTimers: SortedMap[String, Timer]
  ): Unit = {
    reportGauges(codahaleGauges)
    reportCounters(codahaleCounters)
    reportHistograms(codahaleHistograms)
    reportMeters(codahaleMeters)
    reportTimers(codahaleTimers)
  }

  private def reportGauges(gs: SortedMap[String, Gauge[_]]): Unit = {
    gs.asScala.foreach { case (name, gauge) =>
      gauge.getValue match {
        case n: Number =>
          val otelGauge = gauges.computeIfAbsent(name, _ =>
            meter.gaugeBuilder(sanitizeName(name)).build()
          )
          otelGauge.set(n.doubleValue(), Attributes.empty())
        case _ => // non-numeric gauges silently skipped
      }
    }
  }

  private def reportCounters(cs: SortedMap[String, Counter]): Unit = {
    cs.asScala.foreach { case (name, counter) =>
      val current = counter.getCount
      val prev = prevCounterValues.getOrDefault(name, 0L)
      val delta = current - prev
      if (delta != 0L) {
        val otelCounter = counters.computeIfAbsent(name, _ =>
          meter.counterBuilder(sanitizeName(name)).build()
        )
        otelCounter.add(delta)
      }
      prevCounterValues.put(name, current)
    }
  }

  private def reportHistograms(hs: SortedMap[String, Histogram]): Unit = {
    hs.asScala.foreach { case (name, histogram) =>
      val otelHist = histograms.computeIfAbsent(name, _ =>
        meter.histogramBuilder(sanitizeName(name)).build()
      )
      otelHist.record(histogram.getSnapshot.getMedian)
    }
  }

  private def reportMeters(ms: SortedMap[String, com.codahale.metrics.Meter]): Unit = {
    ms.asScala.foreach { case (name, codahaleMeter) =>
      val current = codahaleMeter.getCount
      val prev = prevCounterValues.getOrDefault(name, 0L)
      val delta = current - prev
      if (delta != 0L) {
        val otelCounter = counters.computeIfAbsent(name, _ =>
          meter.counterBuilder(sanitizeName(name)).build()
        )
        otelCounter.add(delta)
      }
      prevCounterValues.put(name, current)
    }
  }

  private def reportTimers(ts: SortedMap[String, Timer]): Unit = {
    ts.asScala.foreach { case (name, timer) =>
      val otelHist = histograms.computeIfAbsent(name, _ =>
        meter.histogramBuilder(sanitizeName(name)).setUnit("ms").build()
      )
      // Snapshot duration is in nanoseconds, convert to ms
      val medianMs = timer.getSnapshot.getMedian / 1e6
      otelHist.record(medianMs)
    }
  }
}

object CodahaleOtelReporter {
  def create(registry: MetricRegistry, meter: Meter): CodahaleOtelReporter =
    new CodahaleOtelReporter(registry, meter)
}
