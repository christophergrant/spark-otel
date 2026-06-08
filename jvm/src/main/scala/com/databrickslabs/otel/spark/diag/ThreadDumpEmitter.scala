package com.databrickslabs.otel.spark.diag

import com.databrickslabs.otel.spark.ListenerConfig
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.logs.{Logger, Severity}

import java.lang.management.{ManagementFactory, ThreadInfo}
import java.time.Instant

class ThreadDumpEmitter(config: ListenerConfig, logger: Logger) {

  private val maxChars: Int = config.diagThreadDumpMaxChars

  def collect(): Unit = {
    val threadMxBean = ManagementFactory.getThreadMXBean
    val allThreads = threadMxBean.dumpAllThreads(true, true)
    val threads = if (config.diagThreadDumpIncludeInternal) allThreads else allThreads.filter(!isOtelThread(_))
    val body = formatThreadDump(threads)
    val truncated = if (body.length > maxChars) body.substring(0, maxChars) + "\n... [truncated]" else body

    val attrs = Attributes.builder()
      .put("event.name", "spark.jvm.thread_dump")
      .put("jvm.thread.count", threads.length.toLong)
      .build()

    logger
      .logRecordBuilder()
      .setSeverity(Severity.INFO)
      .setSeverityText("INFO")
      .setBody(truncated)
      .setTimestamp(Instant.now())
      .setAllAttributes(attrs)
      .emit()
  }

  private def isOtelThread(ti: ThreadInfo): Boolean = {
    val name = ti.getThreadName
    name.startsWith("otel-") || name.startsWith("BatchSpanProcessor") ||
      name.startsWith("BatchLogRecordProcessor") || name.startsWith("PeriodicMetricReader")
  }

  private[diag] def formatThreadDump(threads: Array[ThreadInfo]): String = {
    val sb = new StringBuilder
    threads.foreach { ti =>
      sb.append('"').append(ti.getThreadName).append('"')
      sb.append(" #").append(ti.getThreadId)
      if (ti.isDaemon) sb.append(" daemon")
      sb.append(" prio=").append(ti.getPriority)
      sb.append(" tid=0x").append(java.lang.Long.toHexString(ti.getThreadId))
      sb.append(' ').append(ti.getThreadState)
      if (ti.getLockName != null) {
        sb.append(" on ").append(ti.getLockName)
      }
      sb.append('\n')

      val stackTrace = ti.getStackTrace
      val lockedMonitors = ti.getLockedMonitors
      stackTrace.zipWithIndex.foreach { case (ste, i) =>
        sb.append("\tat ").append(ste).append('\n')
        lockedMonitors.filter(_.getLockedStackDepth == i).foreach { m =>
          sb.append("\t- locked ").append(m).append('\n')
        }
      }

      val lockedSynchronizers = ti.getLockedSynchronizers
      if (lockedSynchronizers.nonEmpty) {
        sb.append("\n\tNumber of locked synchronizers = ").append(lockedSynchronizers.length).append('\n')
        lockedSynchronizers.foreach { ls =>
          sb.append("\t- ").append(ls).append('\n')
        }
      }
      sb.append('\n')
    }
    sb.toString()
  }
}
