package com.databrickslabs.otel.profiler

import java.net.InetAddress
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.LockSupport

object ProfilingLoop {

  private val PollIntervalMs = 2000L
  private val MaxWaitMs = 120000L

  def run(): Unit = {
    try {
      // Quick gate: if system prop explicitly disables, exit immediately
      if (sys.props.getOrElse("spark.otel.profiling.enabled", "false") == "false" &&
          !waitForSparkConf().exists(_.getOrElse("spark.otel.profiling.enabled", "false") == "true")) {
        return
      }

      val sparkProps = waitForSparkConf().getOrElse {
        System.err.println("[pyspark_otel-profiler] SparkEnv not available after timeout, exiting")
        return
      }

      val config = ProfilingConfig.fromMap(sparkProps)
      if (!config.enabled) return

      val session = ProfilerSession.create()
      if (session eq NoOpSession) return

      val executorId = sparkProps.getOrElse("spark.executor.id", "driver")
      val appId = sparkProps.getOrElse("spark.app.id", "unknown")
      val appName = sparkProps.getOrElse("spark.app.name", "unknown")
      val hostName = try { InetAddress.getLocalHost.getHostName } catch { case _: Exception => "unknown" }

      val emitter = new ProfileEmitter(config, executorId, appId, appName, hostName)

      Runtime.getRuntime.addShutdownHook(new Thread(() => {
        session.stopAndDump().foreach { snap =>
          emitter.emit(snap, System.currentTimeMillis() - config.windowSeconds * 1000L, System.currentTimeMillis())
        }
      }, "pyspark_otel-profiler-shutdown"))

      System.err.println(s"[pyspark_otel-profiler] starting: event=${config.event} interval=${config.interval} window=${config.windowSeconds}s executor=$executorId")

      while (!Thread.currentThread().isInterrupted) {
        val windowStart = System.currentTimeMillis()
        session.start(config.event, config.interval)
        LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(config.windowSeconds.toLong))
        if (Thread.currentThread().isInterrupted) {
          Thread.currentThread().interrupt()
          return
        }
        session.stopAndDump().foreach { snap =>
          val windowEnd = System.currentTimeMillis()
          emitter.emit(snap, windowStart, windowEnd)
        }
      }
    } catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
      case e: Exception =>
        System.err.println(s"[pyspark_otel-profiler] fatal error: ${e.getMessage}")
        e.printStackTrace(System.err)
    }
  }

  private def waitForSparkConf(): Option[Map[String, String]] = {
    val deadline = System.currentTimeMillis() + MaxWaitMs
    while (System.currentTimeMillis() < deadline) {
      try {
        val envClass = Class.forName("org.apache.spark.SparkEnv")
        val getMethod = envClass.getMethod("get")
        val env = getMethod.invoke(null)
        if (env != null) {
          val confField = envClass.getMethod("conf")
          val conf = confField.invoke(env)
          val getAllMethod = conf.getClass.getMethod("getAll")
          val all = getAllMethod.invoke(conf).asInstanceOf[Array[(String, String)]]
          return Some(all.toMap)
        }
      } catch {
        case _: ClassNotFoundException => // Spark not on classpath — unlikely but handle
        case _: Exception => // SparkEnv.get() returned null or not ready
      }
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(PollIntervalMs))
      if (Thread.currentThread().isInterrupted) {
        Thread.currentThread().interrupt()
        return None
      }
    }
    None
  }
}
