package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.streaming.{StreamingLogEmitter, StreamingMetricsRecorder}
import org.apache.spark.SparkConf
import org.apache.spark.sql.streaming.StreamingQueryListener

/**
 * Structured Streaming listener that forwards streaming events as OTel log
 * records and records key streaming metrics.
 *
 * Registered via:
 * {{{
 * spark.sql.streaming.streamingQueryListeners=com.databrickslabs.otel.spark.OtelStreamingQueryListener
 * }}}
 *
 * Spark instantiates this with a 1-arg SparkConf constructor. Since the OTel
 * SDK is initialized later by [[OtelEventProcessor.onApplicationStart]], the
 * listener obtains SDK components from [[OtelHolder]] on first event.
 */
class OtelStreamingQueryListener(conf: SparkConf) extends StreamingQueryListener {

  private val config: ListenerConfig = ListenerConfig.fromSparkConf(conf)

  @volatile private var logEmitter: StreamingLogEmitter = _
  @volatile private var metricsRecorder: StreamingMetricsRecorder = _
  @volatile private var initialized: Boolean = false

  private def ensureInitialized(): Boolean = {
    if (initialized) return true
    synchronized {
      if (initialized) return true
      OtelHolder.get() match {
        case Some(components) =>
          logEmitter = new StreamingLogEmitter(components.logger)
          metricsRecorder = new StreamingMetricsRecorder(components.meter)
          initialized = true
          true
        case None => false
      }
    }
  }

  override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {
    if (!config.streamingEnabled || !config.logsEnabled) return
    if (!ensureInitialized()) return
    logEmitter.emitQueryStarted(event)
  }

  override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {
    if (!config.streamingEnabled) return
    if (!ensureInitialized()) return
    if (config.logsEnabled) logEmitter.emitQueryProgress(event)
    if (config.metricsEnabled) metricsRecorder.record(event.progress)
  }

  override def onQueryIdle(event: StreamingQueryListener.QueryIdleEvent): Unit = {
    if (!config.streamingEnabled || !config.logsEnabled) return
    if (!ensureInitialized()) return
    logEmitter.emitQueryIdle(event)
  }

  override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit = {
    if (!config.streamingEnabled || !config.logsEnabled) return
    if (!ensureInitialized()) return
    logEmitter.emitQueryTerminated(event)
  }
}
