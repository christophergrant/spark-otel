package com.databrickslabs.otel.profiler

import one.profiler.{AsyncProfiler, AsyncProfilerLoader, Counter}

case class ProfileSnapshot(collapsed: String, samples: Long)

trait ProfilerSession {
  def start(event: String, interval: String): Unit
  def stopAndDump(): Option[ProfileSnapshot]
}

object ProfilerSession {
  def create(): ProfilerSession =
    try {
      if (AsyncProfilerLoader.isSupported) new AsyncProfilerSession(AsyncProfilerLoader.load())
      else {
        System.err.println("[pyspark_otel-profiler] async-profiler not supported on this platform")
        NoOpSession
      }
    } catch {
      case e: Exception =>
        System.err.println(s"[pyspark_otel-profiler] failed to load async-profiler: ${e.getMessage}")
        NoOpSession
    }
}

private[profiler] class AsyncProfilerSession(profiler: AsyncProfiler) extends ProfilerSession {
  override def start(event: String, interval: String): Unit =
    profiler.execute(s"start,event=$event,interval=$interval")

  override def stopAndDump(): Option[ProfileSnapshot] =
    try {
      val collapsed = profiler.dumpCollapsed(Counter.SAMPLES)
      val samples = profiler.getSamples
      profiler.stop()
      if (collapsed == null || collapsed.isEmpty) None
      else Some(ProfileSnapshot(collapsed, samples))
    } catch {
      case e: Exception =>
        System.err.println(s"[pyspark_otel-profiler] stopAndDump failed: ${e.getMessage}")
        None
    }
}

object NoOpSession extends ProfilerSession {
  override def start(event: String, interval: String): Unit = ()
  override def stopAndDump(): Option[ProfileSnapshot] = None
}
