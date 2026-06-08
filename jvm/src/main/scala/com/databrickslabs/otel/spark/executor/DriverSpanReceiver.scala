package com.databrickslabs.otel.spark.executor

import com.databrickslabs.otel.spark.metrics.DebugMetricsRegistry
import com.databrickslabs.otel.spark.trace.{SerAttrValue, SpanBatchMessage}
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.`export`.SpanExporter
import org.apache.spark.internal.Logging

import java.util
import java.util.concurrent.{ArrayBlockingQueue, ConcurrentHashMap, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.LockSupport

/**
 * Driver-side receiver for executor span batches. Decouples the RPC thread
 * from OTLP export by queuing spans and draining them on a dedicated thread.
 */
class DriverSpanReceiver(
    spanExporter: SpanExporter,
    baseResource: Resource,
    maxQueueSize: Int = 8192,
    exportBatchSize: Int = 512,
    exporterTimeoutMs: Long = 30000L,
    debugMetrics: DebugMetricsRegistry = null
) extends Logging {

  private val queue = new ArrayBlockingQueue[SpanData](maxQueueSize)
  private val droppedOnDriver = new AtomicLong(0L)
  private val receivedCount = new AtomicLong(0L)
  private val exportedCount = new AtomicLong(0L)
  private val executorDropCounts = new ConcurrentHashMap[String, Long]()

  @volatile private var running = true

  private val exporterThread: Thread = {
    val t = new Thread(() => exportLoop(), "otel-driver-span-receiver")
    t.setDaemon(true)
    t.start()
    t
  }

  private val healthThread: Thread = {
    val t = new Thread(() => healthLoop(), "otel-driver-span-health")
    t.setDaemon(true)
    t.start()
    t
  }

  def enqueue(msg: SpanBatchMessage): Unit = {
    if (msg.droppedCount > 0) {
      executorDropCounts.merge(msg.executorId, msg.droppedCount, java.lang.Long.sum)
    }
    val resource = buildExecutorResource(msg.executorId)
    for (span <- msg.spans) {
      receivedCount.incrementAndGet()
      val sd: SpanData = new ReconstructedSpanData(span, resource)
      if (!queue.offer(sd)) {
        droppedOnDriver.incrementAndGet()
      }
    }
  }

  private def buildExecutorResource(executorId: String): Resource = {
    val attrs = io.opentelemetry.api.common.Attributes.builder()
      .put("spark.executor.id", executorId)
      .build()
    baseResource.merge(Resource.create(attrs))
  }

  private def exportLoop(): Unit = {
    val batch = new util.ArrayList[SpanData](exportBatchSize)
    while (running || !queue.isEmpty) {
      try {
        batch.clear()
        val first = queue.poll(1, TimeUnit.SECONDS)
        if (first != null) {
          batch.add(first)
          queue.drainTo(batch, exportBatchSize - 1)
          val startNs = if (debugMetrics != null) System.nanoTime() else 0L
          val success = exportWithRetry(batch)
          if (debugMetrics != null) {
            val durationMs = (System.nanoTime() - startNs) / 1e6
            debugMetrics.driverReceiverExportDuration.record(durationMs)
          }
          if (success) {
            exportedCount.addAndGet(batch.size().toLong)
          } else {
            droppedOnDriver.addAndGet(batch.size().toLong)
            logWarning(s"DriverSpanReceiver export failed after retries; dropped ${batch.size()} spans")
          }
        }
      } catch {
        case _: InterruptedException =>
          // On shutdown we intentionally interrupt the thread to break out of
          // blocking waits. Do not exit early in that case: continue the loop
          // so any queued spans can still be drained.
          if (running) {
            Thread.currentThread().interrupt()
            return
          }
        case e: Exception =>
          logWarning(s"DriverSpanReceiver export error: ${e.getMessage}")
      }
    }
    // Final drain
    batch.clear()
    queue.drainTo(batch)
    if (!batch.isEmpty) {
      try {
        val success = exportWithRetry(batch)
        if (success) {
          exportedCount.addAndGet(batch.size().toLong)
        } else {
          droppedOnDriver.addAndGet(batch.size().toLong)
          logWarning(s"DriverSpanReceiver final drain export failed after retries; dropped ${batch.size()} spans")
        }
      } catch {
        case e: Exception =>
          droppedOnDriver.addAndGet(batch.size().toLong)
          logWarning(s"DriverSpanReceiver final drain export error: ${e.getMessage}")
      }
    }
  }

  /** Attempt export with exponential backoff (up to 3 attempts: 100ms, 200ms, 400ms). */
  private def exportWithRetry(batch: util.ArrayList[SpanData]): Boolean = {
    val maxAttempts = 3
    val baseDelayMs = 100L
    var attempt = 0
    while (attempt < maxAttempts) {
      val result = spanExporter.`export`(batch)
      result.join(exporterTimeoutMs, TimeUnit.MILLISECONDS)
      if (result.isDone && result.isSuccess) return true
      attempt += 1
      if (attempt < maxAttempts) {
        val delayMs = baseDelayMs * (1L << (attempt - 1)) // 100, 200, 400
        Thread.sleep(delayMs)
      }
    }
    false
  }

  private def healthLoop(): Unit = {
    while (running) {
      try {
        LockSupport.parkNanos(TimeUnit.MINUTES.toNanos(1))
        if (Thread.currentThread().isInterrupted) {
          Thread.currentThread().interrupt()
          return
        }
        if (debugMetrics != null) debugMetrics.driverReceiverQueueDepth.set(queue.size().toLong)
        val drops = droppedOnDriver.get()
        val received = receivedCount.get()
        val exported = exportedCount.get()
        val execDrops = new StringBuilder()
        executorDropCounts.forEach { (id, count) =>
          if (execDrops.nonEmpty) execDrops.append(", ")
          execDrops.append(s"$id: $count")
        }
        logInfo(s"DriverSpanReceiver: received=$received exported=$exported " +
          s"dropped_driver=$drops executor_drops={$execDrops}")
        executorDropCounts.clear()
      } catch {
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          return
        case _: Exception => // continue
      }
    }
  }

  def flush(): Unit = {
    // Wait for queue to drain (up to 10s)
    val deadline = System.currentTimeMillis() + 10000
    while (!queue.isEmpty && System.currentTimeMillis() < deadline) {
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(100))
      if (Thread.currentThread().isInterrupted) {
        Thread.currentThread().interrupt()
        return
      }
    }
    try {
      val result = spanExporter.flush()
      result.join(exporterTimeoutMs, TimeUnit.MILLISECONDS)
      if (!(result.isDone && result.isSuccess)) {
        logWarning("DriverSpanReceiver flush failed/timed out")
      }
    } catch {
      case e: Exception =>
        logWarning(s"DriverSpanReceiver flush error: ${e.getMessage}")
    }
  }

  def shutdown(): Unit = {
    running = false
    healthThread.interrupt()
    try {
      // Let exporter thread drain naturally first.
      exporterThread.join(exporterTimeoutMs + 5000L)
    } catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
    }
    if (exporterThread.isAlive) {
      logWarning("DriverSpanReceiver exporter thread did not stop in time; interrupting")
      exporterThread.interrupt()
      try exporterThread.join(1000L)
      catch { case _: InterruptedException => Thread.currentThread().interrupt() }
    }
    try {
      val result = spanExporter.shutdown()
      result.join(exporterTimeoutMs, TimeUnit.MILLISECONDS)
      if (!(result.isDone && result.isSuccess)) {
        logWarning("DriverSpanReceiver exporter shutdown failed/timed out")
      }
    } catch {
      case e: Exception =>
        logWarning(s"DriverSpanReceiver exporter shutdown error: ${e.getMessage}")
    }
  }

  // Visible for testing
  private[spark] def getDroppedOnDriver: Long = droppedOnDriver.get()
  private[spark] def getReceivedCount: Long = receivedCount.get()
  private[spark] def getExportedCount: Long = exportedCount.get()
  private[spark] def getQueueSize: Int = queue.size()
}
