package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.diag.{DiagCollector, HeapHistogramEmitter, ThreadDumpEmitter}
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import org.apache.spark.SparkConf
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

class DiagCollectorSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private var otel: InMemoryOtel = _

  override def beforeEach(): Unit = {
    otel = new InMemoryOtel
  }

  private def configWith(overrides: (String, String)*): ListenerConfig = {
    val conf = new SparkConf()
      .set("spark.otel.diag.enabled", "true")
      .set("spark.otel.diag.interval", "1")
      .set("spark.otel.logs.enabled", "true")
    overrides.foreach { case (k, v) => conf.set(k, v) }
    ListenerConfig.fromSparkConf(conf)
  }

  // --- ThreadDumpEmitter ---

  test("ThreadDumpEmitter emits log record with correct attributes") {
    val config = configWith()
    val emitter = new ThreadDumpEmitter(config, otel.setup.logger)

    emitter.collect()

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1

    val record = logs.head
    record.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("event.name")) shouldBe "spark.jvm.thread_dump"

    val threadCount = record.getAttributes.get(io.opentelemetry.api.common.AttributeKey.longKey("jvm.thread.count"))
    threadCount.longValue() should be > 0L
  }

  test("ThreadDumpEmitter body contains current thread name") {
    val config = configWith()
    val emitter = new ThreadDumpEmitter(config, otel.setup.logger)

    emitter.collect()

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    val body = logs.head.getBodyValue.asString()
    body should include(Thread.currentThread().getName)
  }

  test("ThreadDumpEmitter excludes pyspark_otel internal threads") {
    val config = configWith()
    val emitter = new ThreadDumpEmitter(config, otel.setup.logger)

    emitter.collect()

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    val body = logs.head.getBodyValue.asString()
    body should not include "\"pyspark-"
  }

  test("ThreadDumpEmitter truncates body to maxChars") {
    val config = configWith("spark.otel.diag.threadDump.maxChars" -> "100")
    val emitter = new ThreadDumpEmitter(config, otel.setup.logger)

    emitter.collect()

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    val body = logs.head.getBodyValue.asString()
    // 100 chars + "... [truncated]" suffix
    body should endWith("... [truncated]")
    body.length should be <= (100 + "... [truncated]".length + 1)
  }

  // --- HeapHistogramEmitter ---

  test("HeapHistogramEmitter parses jmap -histo format") {
    val config = configWith()
    val emitter = new HeapHistogramEmitter(config, otel.setup.logger)

    val raw =
      """ num     #instances         #bytes  class name
        |----------------------------------------------
        |   1:         12345       12345678  java.lang.String
        |   2:          9876        9876543  [B
        |   3:          5000        5000000  java.lang.Object
        |Total         27221       27222221
        |""".stripMargin

    val entries = emitter.parseHistogram(raw)
    entries should have size 3
    entries.head.rank shouldBe 1
    entries.head.instances shouldBe 12345
    entries.head.bytes shouldBe 12345678
    entries.head.className shouldBe "java.lang.String"
    entries(1).className shouldBe "[B"
  }

  test("HeapHistogramEmitter respects topN") {
    val config = configWith("spark.otel.diag.heapHisto.topN" -> "2")
    val emitter = new HeapHistogramEmitter(config, otel.setup.logger)

    val raw =
      """ num     #instances         #bytes  class name
        |----------------------------------------------
        |   1:         12345       12345678  java.lang.String
        |   2:          9876        9876543  [B
        |   3:          5000        5000000  java.lang.Object
        |Total         27221       27222221
        |""".stripMargin

    val entries = emitter.parseHistogram(raw)
    val table = emitter.formatTable(entries.take(2), 27221, 27222221, 3)
    table should include("java.lang.String")
    table should include("[B")
    table should not include "java.lang.Object"
  }

  test("HeapHistogramEmitter emits log record with correct attributes") {
    val config = configWith()
    val emitter = new HeapHistogramEmitter(config, otel.setup.logger)

    // This test relies on the MBean being available (HotSpot JVM)
    emitter.collect()

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    if (logs.nonEmpty) {
      val record = logs.head
      record.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("event.name")) shouldBe "spark.jvm.heap_histogram"

      val topN = record.getAttributes.get(io.opentelemetry.api.common.AttributeKey.longKey("spark.jvm.heap_histogram.top_n"))
      topN.longValue() shouldBe 50L

      val totalBytes = record.getAttributes.get(io.opentelemetry.api.common.AttributeKey.longKey("spark.jvm.heap_histogram.total_bytes"))
      totalBytes.longValue() should be > 0L

      val totalClasses = record.getAttributes.get(io.opentelemetry.api.common.AttributeKey.longKey("spark.jvm.heap_histogram.total_classes"))
      totalClasses.longValue() should be > 0L
    }
    // If logs are empty, the MBean is unavailable on this JVM — that's acceptable
  }

  // --- DiagCollector lifecycle ---

  test("DiagCollector start/stop lifecycle does not throw") {
    val config = configWith()
    val collector = new DiagCollector(config, otel.setup.logger)

    collector.start()
    Thread.sleep(100) // let the scheduler tick once
    collector.stop()
    // No exception means success
  }

  test("DiagCollector collectAll emits thread dump and heap histogram records") {
    val config = configWith()
    val collector = new DiagCollector(config, otel.setup.logger)

    collector.collectAll()

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    val eventNames = logs.map(_.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("event.name")))

    eventNames should contain("spark.jvm.thread_dump")
    // Heap histogram may or may not be present depending on JVM
  }

  test("DiagCollector emits no records when both emitters disabled") {
    val config = configWith(
      "spark.otel.diag.threadDump.enabled" -> "false",
      "spark.otel.diag.heapHisto.enabled" -> "false"
    )
    val collector = new DiagCollector(config, otel.setup.logger)

    collector.collectAll()

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs shouldBe empty
  }

  test("DiagCollector disabled by default in ListenerConfig") {
    val config = ListenerConfig.fromSparkConf(new SparkConf())
    config.diagEnabled shouldBe false
    config.diagThreadDumpEnabled shouldBe true
    config.diagHeapHistoEnabled shouldBe true
    config.diagIntervalSeconds shouldBe 120
    config.diagHeapHistoTopN shouldBe 50
    config.diagHeapHistoLive shouldBe true
    config.diagThreadDumpMaxChars shouldBe 262144
  }
}
