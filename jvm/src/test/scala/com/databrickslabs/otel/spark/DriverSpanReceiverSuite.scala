package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.executor.DriverSpanReceiver
import com.databrickslabs.otel.spark.trace.{SerAttrValue, SerializableSpan, SpanBatchMessage}
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.`export`.SpanExporter
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util
import java.util.concurrent.CountDownLatch
import scala.jdk.CollectionConverters._

class DriverSpanReceiverSuite extends AnyFunSuite with Matchers {

  private val baseResource = Resource.create(
    Attributes.of(AttributeKey.stringKey("service.name"), "test-spark")
  )

  private def makeSpan(name: String = "spark.task"): SerializableSpan = SerializableSpan(
    traceId = "0af7651916cd43dd8448eb211c80319c",
    spanId = "b7ad6b7169203331",
    parentSpanId = "",
    traceFlags = 1.toByte,
    name = name,
    kind = 0,
    statusCode = 1,
    statusDescription = "",
    startEpochNanos = 1000000000L,
    endEpochNanos = 2000000000L,
    attributes = Seq("spark.stage.id" -> SerAttrValue.Lng(0L)),
    totalRecordedEvents = 0,
    totalRecordedLinks = 0
  )

  test("enqueued spans are exported to InMemorySpanExporter") {
    val exporter = InMemorySpanExporter.create()
    val receiver = new DriverSpanReceiver(exporter, baseResource, maxQueueSize = 100)

    val msg = SpanBatchMessage("exec-1", Seq(makeSpan(), makeSpan()), 0L)
    receiver.enqueue(msg)

    // Wait for export thread to drain
    Thread.sleep(2000)

    val exported = exporter.getFinishedSpanItems.asScala
    exported should have size 2
    exported.head.getName shouldBe "spark.task"
    exported.head.getResource.getAttributes.get(AttributeKey.stringKey("spark.executor.id")) shouldBe "exec-1"

    receiver.shutdown()
  }

  test("queue overflow increments droppedOnDriver") {
    // Use a blocking exporter so the queue stays full
    val latch = new CountDownLatch(1)
    val blockingExporter = new SpanExporter {
      override def `export`(spans: util.Collection[SpanData]): CompletableResultCode = {
        latch.await() // block until released
        CompletableResultCode.ofSuccess()
      }
      override def flush(): CompletableResultCode = CompletableResultCode.ofSuccess()
      override def shutdown(): CompletableResultCode = {
        latch.countDown()
        CompletableResultCode.ofSuccess()
      }
    }
    val receiver = new DriverSpanReceiver(blockingExporter, baseResource, maxQueueSize = 5)

    // First span will be picked up by the exporter thread (which blocks on export)
    receiver.enqueue(SpanBatchMessage("exec-1", Seq(makeSpan()), 0L))
    Thread.sleep(200) // let exporter thread pick up the first span

    // Now enqueue more than queue capacity — queue should be empty, so we need 5 to fill + extras to drop
    val spans = (1 to 10).map(_ => makeSpan())
    receiver.enqueue(SpanBatchMessage("exec-1", spans, 0L))

    receiver.getDroppedOnDriver should be > 0L
    receiver.getReceivedCount shouldBe 11L

    latch.countDown()
    receiver.shutdown()
  }

  test("executor drop counts are tracked") {
    val exporter = InMemorySpanExporter.create()
    val receiver = new DriverSpanReceiver(exporter, baseResource)

    receiver.enqueue(SpanBatchMessage("exec-1", Seq(makeSpan()), droppedCount = 10L))
    receiver.enqueue(SpanBatchMessage("exec-2", Seq(makeSpan()), droppedCount = 5L))

    Thread.sleep(2000)
    receiver.getReceivedCount shouldBe 2L

    receiver.shutdown()
  }

  test("flush drains queue") {
    val exporter = InMemorySpanExporter.create()
    val receiver = new DriverSpanReceiver(exporter, baseResource)

    val spans = (1 to 10).map(_ => makeSpan())
    receiver.enqueue(SpanBatchMessage("exec-1", spans, 0L))

    receiver.flush()

    val exported = exporter.getFinishedSpanItems.asScala
    exported should have size 10
    receiver.getQueueSize shouldBe 0

    receiver.shutdown()
  }

  test("failed exports increment dropped count and do not increment exported count") {
    val failingExporter = new SpanExporter {
      override def `export`(spans: util.Collection[SpanData]): CompletableResultCode =
        CompletableResultCode.ofFailure()

      override def flush(): CompletableResultCode = CompletableResultCode.ofSuccess()
      override def shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()
    }
    val receiver = new DriverSpanReceiver(failingExporter, baseResource, maxQueueSize = 100, exportBatchSize = 10)
    receiver.enqueue(SpanBatchMessage("exec-1", Seq(makeSpan(), makeSpan(), makeSpan()), 0L))

    val deadline = System.currentTimeMillis() + 5000L
    while (receiver.getDroppedOnDriver < 3L && System.currentTimeMillis() < deadline) {
      Thread.sleep(50)
    }

    receiver.getExportedCount shouldBe 0L
    receiver.getDroppedOnDriver shouldBe 3L
    receiver.shutdown()
  }

  test("shutdown completes without error") {
    val exporter = InMemorySpanExporter.create()
    val receiver = new DriverSpanReceiver(exporter, baseResource)
    receiver.enqueue(SpanBatchMessage("exec-1", Seq(makeSpan()), 0L))
    noException should be thrownBy receiver.shutdown()
  }

  test("shutdown drains queued spans when called immediately") {
    val exporter = InMemorySpanExporter.create()
    val receiver = new DriverSpanReceiver(exporter, baseResource, maxQueueSize = 2000, exportBatchSize = 256)
    val batch = (1 to 500).map(i => makeSpan(s"spark.task.$i"))
    receiver.enqueue(SpanBatchMessage("exec-1", batch, 0L))

    // Call shutdown immediately after enqueue to exercise drain-on-shutdown path.
    receiver.shutdown()

    receiver.getReceivedCount shouldBe 500L
    receiver.getDroppedOnDriver shouldBe 0L
    receiver.getExportedCount shouldBe 500L
  }
}
