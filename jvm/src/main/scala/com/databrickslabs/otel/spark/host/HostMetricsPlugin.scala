package com.databrickslabs.otel.spark.host

import com.databrickslabs.otel.spark.ListenerConfig
import com.databrickslabs.otel.spark.metrics.OtelHolder
import org.apache.spark.SparkContext
import org.apache.spark.api.plugin.{DriverPlugin, ExecutorPlugin, PluginContext, SparkPlugin}

import java.util
import java.util.concurrent.{Executors, ScheduledFuture, TimeUnit}
import java.util.concurrent.locks.LockSupport

/**
 * SparkPlugin that collects host-level metrics from /proc on both driver and executor nodes.
 *
 * Activation: `spark.plugins=com.databrickslabs.otel.spark.host.HostMetricsPlugin`
 *
 * Executor metrics are sent to the driver over Spark's internal RPC (zero new connections).
 * The driver records all metrics (its own + executor snapshots) via OTel Meter.
 */
class HostMetricsPlugin extends SparkPlugin {
  override def driverPlugin(): DriverPlugin = new HostMetricsDriverPlugin()
  override def executorPlugin(): ExecutorPlugin = new HostMetricsExecutorPlugin()
}

private class HostMetricsDriverPlugin extends DriverPlugin with org.apache.spark.internal.Logging {

  @volatile private var recorder: HostMetricsRecorder = _
  @volatile private var scheduler: java.util.concurrent.ScheduledExecutorService = _
  @volatile private var collectionTask: ScheduledFuture[_] = _
  @volatile private var config: ListenerConfig = _
  @volatile private var shuffleServiceMetricsEnabled = false
  @volatile private var shuffleServicePort = 7337

  override def init(sc: SparkContext, pluginContext: PluginContext): util.Map[String, String] = {
    config = ListenerConfig.fromSparkConf(pluginContext.conf())
    shuffleServiceMetricsEnabled =
      config.hostShuffleServiceEnabled && pluginContext.conf().getBoolean("spark.shuffle.service.enabled", defaultValue = false)
    shuffleServicePort = pluginContext.conf().getInt("spark.shuffle.service.port", 7337)

    if (!config.hostEnabled) return util.Collections.emptyMap()

    scheduler = Executors.newSingleThreadScheduledExecutor(r => {
      val t = new Thread(r, "otel-host-metrics-driver")
      t.setDaemon(true)
      t
    })

    // OtelHolder may not be initialized yet (DriverPlugin.init runs before
    // OtelEventProcessor.onApplicationStart). Use deferred init with backoff.
    scheduler.submit(new Runnable {
      override def run(): Unit = {
        val deadline = System.currentTimeMillis() + 60000L
        var meter: Option[io.opentelemetry.api.metrics.Meter] = None
        while (meter.isEmpty && System.currentTimeMillis() < deadline) {
          meter = OtelHolder.getMeter()
          if (meter.isEmpty) {
            LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(5))
            if (Thread.currentThread().isInterrupted) {
              Thread.currentThread().interrupt()
              return
            }
          }
        }
        meter match {
          case Some(m) =>
            val registry = new HostMetricsRegistry(m)
            recorder = new HostMetricsRecorder(
              registry,
              diskDetailedMetricsEnabled = config.hostDiskDetailedMetricsEnabled,
              shuffleServiceDetailedMetricsEnabled = config.hostShuffleServiceDetailedMetricsEnabled,
              executorExtendedMetricsEnabled = config.hostExecutorExtendedMetricsEnabled
            )
            val intervalSec = config.hostIntervalSeconds.toLong

            collectionTask = scheduler.scheduleAtFixedRate(
              () => collectDriverMetrics(),
              0L, intervalSec, TimeUnit.SECONDS
            )
            logInfo(s"Driver collection started (interval=${intervalSec}s)")

          case None =>
            logWarning("OtelHolder.getMeter() not available after 60s, driver host metrics disabled")
        }
      }
    })

    util.Collections.emptyMap()
  }

  private def collectDriverMetrics(): Unit = {
    try {
      val snap = ProcReader.snapshot(
        diskDeviceFilter = config.hostDiskDevices,
        netInterfaceFilter = config.hostNetInterfaces,
        shuffleServiceEnabled = shuffleServiceMetricsEnabled,
        shuffleServicePort = shuffleServicePort
      ).copy(sourceId = "driver")
      recorder.recordDriver(snap)
    } catch {
      case e: Exception =>
        logWarning(s"Driver collection error: ${e.getMessage}", e)
    }
  }

  override def receive(message: Any): AnyRef = {
    message match {
      case snap: HostMetricsSnapshot if recorder != null =>
        try { recorder.recordExecutor(snap) }
        catch { case e: Exception =>
          logWarning(s"Error recording executor snapshot from ${snap.hostname}: ${e.getMessage}", e)
        }
      case _ => // ignore messages before recorder is ready or unknown types
    }
    null
  }

  override def shutdown(): Unit = {
    if (collectionTask != null) collectionTask.cancel(false)
    if (scheduler != null) {
      scheduler.shutdown()
      scheduler.awaitTermination(5, TimeUnit.SECONDS)
    }
  }
}

private class HostMetricsExecutorPlugin extends ExecutorPlugin with org.apache.spark.internal.Logging {

  @volatile private var scheduler: java.util.concurrent.ScheduledExecutorService = _
  @volatile private var collectionTask: ScheduledFuture[_] = _
  @volatile private var shuffleServiceMetricsEnabled = false
  @volatile private var shuffleServicePort = 7337

  override def init(ctx: PluginContext, extraConf: util.Map[String, String]): Unit = {
    val config = ListenerConfig.fromSparkConf(ctx.conf())
    if (!config.hostEnabled) return
    shuffleServiceMetricsEnabled =
      config.hostShuffleServiceEnabled && ctx.conf().getBoolean("spark.shuffle.service.enabled", defaultValue = false)
    shuffleServicePort = ctx.conf().getInt("spark.shuffle.service.port", 7337)

    scheduler = Executors.newSingleThreadScheduledExecutor(r => {
      val t = new Thread(r, s"otel-host-metrics-exec-${ctx.executorID()}")
      t.setDaemon(true)
      t
    })

    val intervalSec = config.hostIntervalSeconds.toLong
    collectionTask = scheduler.scheduleAtFixedRate(() => {
      try {
        val snap = ProcReader.snapshot(
          diskDeviceFilter = config.hostDiskDevices,
          netInterfaceFilter = config.hostNetInterfaces,
          shuffleServiceEnabled = shuffleServiceMetricsEnabled,
          shuffleServicePort = shuffleServicePort
        ).copy(sourceId = s"executor:${ctx.executorID()}")
        ctx.send(snap)
      } catch {
        case e: Exception =>
          logWarning(s"Executor ${ctx.executorID()} collection error: ${e.getMessage}", e)
      }
    }, 0L, intervalSec, TimeUnit.SECONDS)

    logInfo(s"Executor ${ctx.executorID()} collection started (interval=${intervalSec}s)")
  }

  override def shutdown(): Unit = {
    if (collectionTask != null) collectionTask.cancel(false)
    if (scheduler != null) {
      scheduler.shutdown()
      scheduler.awaitTermination(5, TimeUnit.SECONDS)
    }
  }
}
