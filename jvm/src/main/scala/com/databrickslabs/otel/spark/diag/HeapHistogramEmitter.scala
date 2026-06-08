package com.databrickslabs.otel.spark.diag

import com.databrickslabs.otel.spark.ListenerConfig
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.logs.{Logger, Severity}

import java.lang.management.ManagementFactory
import java.time.Instant
import javax.management.ObjectName
import scala.util.Try

class HeapHistogramEmitter(config: ListenerConfig, logger: Logger) extends org.apache.spark.internal.Logging {

  private val topN: Int = config.diagHeapHistoTopN
  private val live: Boolean = config.diagHeapHistoLive

  /** True if the DiagnosticCommand MBean is available (HotSpot JVM). */
  private val available: Boolean = {
    Try {
      val server = ManagementFactory.getPlatformMBeanServer
      val name = new ObjectName("com.sun.management:type=DiagnosticCommand")
      server.getMBeanInfo(name)
      true
    }.getOrElse {
      logWarning("DiagnosticCommand MBean not available — heap histograms disabled")
      false
    }
  }

  @volatile private var warnedOnce = false

  def collect(): Unit = {
    if (!available) return

    Try {
      val raw = invokeGcClassHistogram()
      val entries = parseHistogram(raw)
      emitLogRecord(entries)
    }.recover { case e =>
      if (!warnedOnce) {
        logWarning(s"Heap histogram collection failed: ${e.getMessage}", e)
        warnedOnce = true
      }
    }
  }

  private def invokeGcClassHistogram(): String = {
    val server = ManagementFactory.getPlatformMBeanServer
    val name = new ObjectName("com.sun.management:type=DiagnosticCommand")
    // gcClassHistogram accepts String[]. Empty array = live objects (triggers GC).
    // "-all" = all objects (no GC trigger).
    val args: Array[AnyRef] = if (live) {
      Array(Array.empty[String].asInstanceOf[AnyRef])
    } else {
      Array(Array("-all").asInstanceOf[AnyRef])
    }
    val signature: Array[String] = Array("[Ljava.lang.String;")
    server.invoke(name, "gcClassHistogram", args, signature).asInstanceOf[String]
  }

  /** Parse jmap -histo output format into structured entries. */
  private[spark] def parseHistogram(raw: String): Seq[HistogramEntry] = {
    // Format:
    //  num     #instances         #bytes  class name
    // -------------------------------------------
    //    1:        12345       12345678  java.lang.String
    //    2:         9876        9876543  [B
    // ...
    // Total        99999      999999999
    raw.linesIterator
      .filter(_.matches("\\s*\\d+:.*"))
      .flatMap { line =>
        Try {
          val parts = line.trim.split("\\s+")
          // parts(0) = "1:", parts(1) = instances, parts(2) = bytes, parts(3) = className
          HistogramEntry(
            rank = parts(0).stripSuffix(":").toInt,
            instances = parts(1).toLong,
            bytes = parts(2).toLong,
            className = parts(3)
          )
        }.toOption
      }
      .toSeq
  }

  private def emitLogRecord(allEntries: Seq[HistogramEntry]): Unit = {
    val top = allEntries.take(topN)
    val totalInstances = allEntries.map(_.instances).sum
    val totalBytes = allEntries.map(_.bytes).sum
    val totalClasses = allEntries.size

    val body = formatTable(top, totalInstances, totalBytes, totalClasses)

    val attrs = Attributes.builder()
      .put("event.name", "spark.jvm.heap_histogram")
      .put("spark.jvm.heap_histogram.top_n", topN.toLong)
      .put("spark.jvm.heap_histogram.total_bytes", totalBytes)
      .put("spark.jvm.heap_histogram.total_instances", totalInstances)
      .put("spark.jvm.heap_histogram.total_classes", totalClasses.toLong)
      .build()

    logger
      .logRecordBuilder()
      .setSeverity(Severity.INFO)
      .setSeverityText("INFO")
      .setBody(body)
      .setTimestamp(Instant.now())
      .setAllAttributes(attrs)
      .emit()
  }

  private[spark] def formatTable(entries: Seq[HistogramEntry], totalInstances: Long, totalBytes: Long, totalClasses: Int): String = {
    val sb = new StringBuilder
    sb.append(f"${"num"}%5s  ${"#instances"}%15s  ${"#bytes"}%15s  class name\n")
    sb.append("-" * 60).append('\n')
    entries.foreach { e =>
      sb.append(f"${e.rank}%5d: ${e.instances}%15d  ${e.bytes}%15d  ${e.className}\n")
    }
    sb.append("-" * 60).append('\n')
    sb.append(f"Total: ${totalInstances}%15d  ${totalBytes}%15d  ($totalClasses%d classes)\n")
    sb.toString()
  }
}

private[spark] case class HistogramEntry(rank: Int, instances: Long, bytes: Long, className: String)
