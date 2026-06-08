package com.databrickslabs.otel.spark.metrics

import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.logs.data.LogRecordData
import io.opentelemetry.sdk.logs.`export`.LogRecordExporter
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.`export`.MetricExporter
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.`export`.SpanExporter

import org.apache.spark.internal.Logging

import java.util
import java.util.concurrent.atomic.AtomicLong

/**
 * Delegating exporters that log failures via Spark's Log4j.
 *
 * The OTel SDK's batch processors use java.util.logging which is invisible
 * on Databricks. These wrappers surface export errors in the driver logs
 * so operators can diagnose auth/endpoint issues.
 *
 * Rate-limited: logs at most once per minute per signal to avoid flooding.
 */
object LoggingExporters extends Logging {

  private val RateLimitMs = 60_000L

  class Spans(delegate: SpanExporter, debugMetrics: DebugMetricsRegistry = null) extends SpanExporter {
    private val lastErrorLog = new AtomicLong(0L)
    private val droppedCount = new AtomicLong(0L)

    override def `export`(spans: util.Collection[SpanData]): CompletableResultCode = {
      if (debugMetrics != null) debugMetrics.exportSpansCount.add(spans.size().toLong)
      exportWithLogging("spans", spans.size(), lastErrorLog, droppedCount)(
        if (debugMetrics != null) debugMetrics.exportSpansDropped.add(spans.size().toLong),
        delegate.`export`(spans)
      )
    }

    override def flush(): CompletableResultCode = delegate.flush()
    override def shutdown(): CompletableResultCode = delegate.shutdown()
  }

  class Logs(delegate: LogRecordExporter, debugMetrics: DebugMetricsRegistry = null) extends LogRecordExporter {
    private val lastErrorLog = new AtomicLong(0L)
    private val droppedCount = new AtomicLong(0L)

    override def `export`(logs: util.Collection[LogRecordData]): CompletableResultCode = {
      if (debugMetrics != null) debugMetrics.exportLogsCount.add(logs.size().toLong)
      exportWithLogging("logs", logs.size(), lastErrorLog, droppedCount)(
        if (debugMetrics != null) debugMetrics.exportLogsDropped.add(logs.size().toLong),
        delegate.`export`(logs)
      )
    }

    override def flush(): CompletableResultCode = delegate.flush()
    override def shutdown(): CompletableResultCode = delegate.shutdown()
  }

  class Metrics(delegate: MetricExporter, debugMetrics: DebugMetricsRegistry = null) extends MetricExporter {
    private val lastErrorLog = new AtomicLong(0L)
    private val droppedCount = new AtomicLong(0L)

    override def `export`(metrics: util.Collection[MetricData]): CompletableResultCode = {
      if (debugMetrics != null) debugMetrics.exportMetricsCount.add(metrics.size().toLong)
      exportWithLogging("metrics", metrics.size(), lastErrorLog, droppedCount)(
        if (debugMetrics != null) debugMetrics.exportMetricsDropped.add(metrics.size().toLong),
        delegate.`export`(metrics)
      )
    }

    override def getAggregationTemporality(instrumentType: io.opentelemetry.sdk.metrics.InstrumentType): io.opentelemetry.sdk.metrics.data.AggregationTemporality =
      delegate.getAggregationTemporality(instrumentType)
    override def getDefaultAggregation(instrumentType: io.opentelemetry.sdk.metrics.InstrumentType): io.opentelemetry.sdk.metrics.Aggregation =
      delegate.getDefaultAggregation(instrumentType)
    override def flush(): CompletableResultCode = delegate.flush()
    override def shutdown(): CompletableResultCode = delegate.shutdown()
  }

  private def maybeLog(signal: String, batchSize: Int, lastLog: AtomicLong, dropped: AtomicLong): Unit = {
    val now = System.currentTimeMillis()
    val prev = lastLog.get()
    if (now - prev > RateLimitMs && lastLog.compareAndSet(prev, now)) {
      val total = dropped.get()
      logError(s"OTLP $signal export FAILED — $batchSize in this batch, $total total dropped. " +
        "Check endpoint URL, auth credentials, and network connectivity.")
    }
  }

  private def exportWithLogging(
      signal: String,
      batchSize: Int,
      lastErrorLog: AtomicLong,
      droppedCount: AtomicLong
  )(
      onDrop: => Unit,
      exportFn: => CompletableResultCode
  ): CompletableResultCode =
    try {
      val result = exportFn
      result.whenComplete { () =>
        if (!result.isSuccess) {
          droppedCount.addAndGet(batchSize)
          onDrop
          maybeLog(signal, batchSize, lastErrorLog, droppedCount)
        }
      }
      result
    } catch {
      case e: Exception =>
        droppedCount.addAndGet(batchSize)
        onDrop
        maybeLog(signal, batchSize, lastErrorLog, droppedCount)
        logError(s"OTLP $signal export threw before returning a result: ${e.getMessage}", e)
        val failed = new CompletableResultCode()
        failed.fail()
        failed
    }
}
