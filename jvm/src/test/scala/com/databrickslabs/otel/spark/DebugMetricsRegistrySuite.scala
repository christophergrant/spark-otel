package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.DebugMetricsRegistry
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class DebugMetricsRegistrySuite extends AnyFunSuite with Matchers {

  test("all instruments register without error") {
    val meterProvider = SdkMeterProvider.builder().build()
    val meter = meterProvider.get("test")
    val registry = new DebugMetricsRegistry(meter)

    // Verify counters are non-null
    registry.exportSpansCount should not be null
    registry.exportSpansDropped should not be null
    registry.exportLogsCount should not be null
    registry.exportLogsDropped should not be null
    registry.exportMetricsCount should not be null
    registry.exportMetricsDropped should not be null
    registry.rpcSpansBytes should not be null
    registry.rpcSpansCount should not be null
    registry.rpcSpansDropped should not be null

    // Verify gauges and histogram
    registry.driverReceiverQueueDepth should not be null
    registry.driverReceiverExportDuration should not be null
    registry.listenerQueueDepth should not be null
    registry.listenerEventsDropped should not be null
    registry.listenerEventsProcessed should not be null

    meterProvider.close()
  }

  test("counters can be incremented") {
    val meterProvider = SdkMeterProvider.builder().build()
    val meter = meterProvider.get("test")
    val registry = new DebugMetricsRegistry(meter)

    // Verify we can call add without error
    registry.exportSpansCount.add(10)
    registry.exportSpansDropped.add(1)
    registry.rpcSpansBytes.add(4096)
    registry.rpcSpansCount.add(5)
    registry.listenerEventsProcessed.add(100)
    registry.listenerEventsDropped.add(2)

    // Verify gauges can be set
    registry.driverReceiverQueueDepth.set(42)
    registry.listenerQueueDepth.set(100)

    // Verify histogram can record
    registry.driverReceiverExportDuration.record(15.5)

    meterProvider.close()
  }
}
