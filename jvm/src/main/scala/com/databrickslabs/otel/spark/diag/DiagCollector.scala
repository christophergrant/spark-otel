package com.databrickslabs.otel.spark.diag

import com.databrickslabs.otel.spark.ListenerConfig
import io.opentelemetry.api.logs.Logger

import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}

class DiagCollector(config: ListenerConfig, logger: Logger) extends org.apache.spark.internal.Logging {

  private val threadDumpEmitter: ThreadDumpEmitter =
    if (config.diagThreadDumpEnabled) new ThreadDumpEmitter(config, logger) else null

  private val heapHistogramEmitter: HeapHistogramEmitter =
    if (config.diagHeapHistoEnabled) new HeapHistogramEmitter(config, logger) else null

  @volatile private var scheduler: ScheduledExecutorService = _

  def start(): Unit = {
    if (threadDumpEmitter == null && heapHistogramEmitter == null) return

    val exec = Executors.newSingleThreadScheduledExecutor { r =>
      val t = new Thread(r, "otel-diag")
      t.setDaemon(true)
      t
    }
    scheduler = exec

    val interval = config.diagIntervalSeconds.toLong
    exec.scheduleAtFixedRate(
      () => collectAll(),
      interval,
      interval,
      TimeUnit.SECONDS
    )
  }

  def stop(): Unit = {
    val exec = scheduler
    if (exec != null) {
      exec.shutdown()
      try {
        if (!exec.awaitTermination(5, TimeUnit.SECONDS)) {
          exec.shutdownNow()
        }
      } catch {
        case _: InterruptedException =>
          exec.shutdownNow()
          Thread.currentThread().interrupt()
      }
      scheduler = null
    }
  }

  private[spark] def collectAll(): Unit = {
    try {
      if (threadDumpEmitter != null) threadDumpEmitter.collect()
    } catch {
      case e: Exception =>
        logWarning(s"Thread dump collection failed: ${e.getMessage}", e)
    }
    try {
      if (heapHistogramEmitter != null) heapHistogramEmitter.collect()
    } catch {
      case e: Exception =>
        logWarning(s"Heap histogram collection failed: ${e.getMessage}", e)
    }
  }
}
