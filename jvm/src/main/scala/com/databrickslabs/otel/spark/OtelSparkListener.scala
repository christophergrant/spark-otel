package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.DebugMetricsRegistry
import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging
import org.apache.spark.scheduler._

import java.util.concurrent.{ExecutorService, LinkedBlockingQueue, RejectedExecutionException, ThreadPoolExecutor, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

/**
 * Listener registered via `spark.extraListeners`.
 *
 * On application start, creates an [[OtelEventProcessor]] and completes the
 * app-start bootstrap inline before handing subsequent events to the dedicated
 * single-thread executor ("otel-listener"). Context-bearing start events
 * (application start, SQL execution start, job start, stage submitted) also
 * run inline so QueryExecutionListener and executor/task correlation can see
 * the active SQL/job/stage spans before short-lived Databricks jobs race ahead.
 *
 * Events are enqueued instantly (non-blocking) on the shared bus thread,
 * then processed sequentially on the otel-listener thread.
 */
class OtelSparkListener(conf: SparkConf) extends SparkListener with Logging {

  private val config = ListenerConfig.fromSparkConf(conf)

  @volatile private var processor: OtelEventProcessor = _
  @volatile private var executor: ExecutorService = _
  @volatile private var initFailed: Boolean = false
  private val lastWarningTime = new AtomicLong(0L)
  @volatile private var debugMetrics: DebugMetricsRegistry = _
  private val initLock = new AnyRef
  private val droppedCount = new AtomicLong(0L)
  private val droppedReported = new AtomicLong(0L)
  private val stopped = new AtomicBoolean(false)
  @volatile private var shutdownDrainer: Runnable = _

  /** Interval between periodic "telemetry disabled" warnings (5 minutes). */
  private val WarningIntervalMs: Long = 5 * 60 * 1000L

  override def onApplicationStart(event: SparkListenerApplicationStart): Unit = {
    if (processor != null) return

    initLock.synchronized {
      if (processor == null) {
        var exec: ThreadPoolExecutor = null
        try {
          val queue = new LinkedBlockingQueue[Runnable](config.listenerQueueCapacity)
          val drops = droppedCount
          exec = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, queue, { r: Runnable =>
            val t = new Thread(r, "otel-listener")
            t.setDaemon(true)
            t
          }, new java.util.concurrent.RejectedExecutionHandler {
            override def rejectedExecution(r: Runnable, executor: ThreadPoolExecutor): Unit = {
              // Drop the INCOMING event (newest), not the oldest. Start events
              // (SQL start, job start, stage submitted) arrive first and are
              // critical for trace hierarchy — losing them creates orphaned spans.
              drops.incrementAndGet()
            }
          })
          val proc = OtelEventProcessor.create(config, event, sparkConf = Some(conf))
          executor = exec
          processor = proc
          debugMetrics = proc.debugMetrics.orNull
          shutdownDrainer = OtelSetup.registerShutdownDrainer(new Runnable {
            override def run(): Unit = drainAndStop(None, "JVMShutdown")
          })
          // App-start bootstrap publishes the shared logger/meter handles used by
          // QueryExecutionListener and other early listeners. Running it inline
          // avoids dropping the first SQL/task logs on short-lived sessions.
          proc.onApplicationStart(event)
          logInfo(s"OtelEventProcessor initialized on dedicated 'otel-listener' thread (queue capacity=${config.listenerQueueCapacity})")
        } catch {
          case e: Exception =>
            initFailed = true
            if (exec != null) exec.shutdownNow()
            logError(s"Failed to initialize OTel processor: ${e.getMessage}", e)
            // Fail-fast modes are explicit startup contracts.
            if (config.authFailFast || config.connectionValidate) {
              throw e
            }
        }
      }
    }
  }

  override def onApplicationEnd(event: SparkListenerApplicationEnd): Unit =
    drainAndStop(Some(event), "ApplicationEnd")

  override def onJobStart(event: SparkListenerJobStart): Unit = {
    warnIfDisabled()
    processInline(_.onJobStart(event), "JobStart")
  }

  override def onJobEnd(event: SparkListenerJobEnd): Unit =
    dispatch(_.onJobEnd(event), "JobEnd")

  override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit = {
    warnIfDisabled()
    processInline(_.onStageSubmitted(event), "StageSubmitted")
  }

  override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
    dispatch(_.onStageCompleted(event), "StageCompleted")

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
    dispatch(_.onTaskEnd(event), "TaskEnd")

  override def onExecutorAdded(event: SparkListenerExecutorAdded): Unit =
    dispatch(_.onExecutorAdded(event), "ExecutorAdded")

  override def onExecutorRemoved(event: SparkListenerExecutorRemoved): Unit =
    dispatch(_.onExecutorRemoved(event), "ExecutorRemoved")

  override def onOtherEvent(event: SparkListenerEvent): Unit =
    event match {
      case _: org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart =>
        warnIfDisabled()
        processInline(_.onOtherEvent(event), event.getClass.getSimpleName)
      case _ =>
        dispatch(_.onOtherEvent(event), event.getClass.getSimpleName)
    }

  /** Enqueue work on the otel-listener thread. Non-blocking on the shared bus thread. */
  private def dispatch(fn: OtelEventProcessor => Unit, eventName: String = "unknown"): Unit = {
    val proc = processor
    val exec = executor
    if (proc != null && exec != null) {
      exec.execute(() => {
        try fn(proc)
        catch {
          case e: Exception =>
            logWarning(s"Event processing failed for $eventName: ${e.getMessage}")
        }
      })
    }
  }

  /** Drain queued listener events before application-end/shutdown flushes the SDK. */
  private def drainAndStop(event: Option[SparkListenerApplicationEnd], source: String): Unit = {
    val proc = processor
    val exec = executor
    if (proc == null || exec == null || !stopped.compareAndSet(false, true)) return

    try {
      val future = exec.submit(new Runnable {
        override def run(): Unit = {
          event.foreach(proc.onApplicationEnd)
        }
      })
      try future.get(config.exporterTimeoutMs, TimeUnit.MILLISECONDS)
      catch {
        case _: TimeoutException =>
          logWarning(s"Timed out waiting ${config.exporterTimeoutMs}ms for OTel listener queue to drain during $source.")
      }
    } catch {
      case _: RejectedExecutionException =>
      case e: Exception =>
        logWarning(s"Could not drain OTel listener queue during $source: ${e.getMessage}")
    } finally {
      exec.shutdown()
      OtelSetup.unregisterShutdownDrainer(shutdownDrainer)
    }
  }

  /** Process context-establishing events inline so downstream listeners can
   *  immediately look up the active span context on the same driver thread. */
  private def processInline(fn: OtelEventProcessor => Unit, eventName: String): Unit = {
    val proc = processor
    if (proc != null) {
      try fn(proc)
      catch {
        case e: Exception =>
          logWarning(s"Event processing failed for $eventName: ${e.getMessage}")
      }
    }
  }

  /** Log a periodic warning when OTel init failed so users notice telemetry is disabled.
   *  Also logs event queue drop counts when the bounded queue is full. */
  private def warnIfDisabled(): Unit = {
    val now = System.currentTimeMillis()
    val prev = lastWarningTime.get()
    if (now - prev > WarningIntervalMs && lastWarningTime.compareAndSet(prev, now)) {
      if (initFailed) {
        logWarning("OTel telemetry is DISABLED due to initialization failure. " +
          "Check driver logs for the root cause. All Spark events are being dropped.")
      }
      val drops = droppedCount.get()
      if (drops > 0) {
        logWarning(s"OTel listener event queue: $drops events dropped (queue capacity=${config.listenerQueueCapacity}). " +
          "Consider increasing spark.otel.listener.queue.capacity.")
      }
      val dm = debugMetrics
      if (dm != null) {
        val exec = executor
        if (exec != null) {
          exec match {
            case tpe: ThreadPoolExecutor => dm.listenerQueueDepth.set(tpe.getQueue.size().toLong)
            case _ =>
          }
        }
        if (drops > 0) {
          val prev = droppedReported.getAndSet(drops)
          val delta = drops - prev
          if (delta > 0) dm.listenerEventsDropped.add(delta)
        }
      }
    }
  }
}
