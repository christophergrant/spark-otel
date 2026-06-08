package com.databrickslabs.otel.spark.metrics

import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics._

/**
 * Debug instruments for measuring telemetry overhead: export counts/drops,
 * RPC byte volumes, queue depths, and export latencies.
 *
 * Registered on the existing Meter. Gated by `spark.otel.debug.metrics.enabled=false`
 * so zero overhead when not profiling.
 */
class DebugMetricsRegistry(meter: Meter) {

  // --- Export pipeline ---

  val exportSpansCount: LongCounter = meter
    .counterBuilder("otel.debug.export.spans.count")
    .setDescription("Spans submitted to OTLP")
    .setUnit("{spans}")
    .build()

  val exportSpansDropped: LongCounter = meter
    .counterBuilder("otel.debug.export.spans.dropped")
    .setDescription("Spans failed to export")
    .setUnit("{spans}")
    .build()

  val exportLogsCount: LongCounter = meter
    .counterBuilder("otel.debug.export.logs.count")
    .setDescription("Logs submitted to OTLP")
    .setUnit("{logs}")
    .build()

  val exportLogsDropped: LongCounter = meter
    .counterBuilder("otel.debug.export.logs.dropped")
    .setDescription("Logs failed to export")
    .setUnit("{logs}")
    .build()

  val exportMetricsCount: LongCounter = meter
    .counterBuilder("otel.debug.export.metrics.count")
    .setDescription("Metrics submitted to OTLP")
    .setUnit("{metrics}")
    .build()

  val exportMetricsDropped: LongCounter = meter
    .counterBuilder("otel.debug.export.metrics.dropped")
    .setDescription("Metrics failed to export")
    .setUnit("{metrics}")
    .build()

  // --- Executor→Driver RPC ---

  val rpcSpansBytes: LongCounter = meter
    .counterBuilder("otel.debug.rpc.spans.bytes")
    .setDescription("Bytes serialized executor→driver")
    .setUnit("By")
    .build()

  val rpcSpansCount: LongCounter = meter
    .counterBuilder("otel.debug.rpc.spans.count")
    .setDescription("Spans sent via RPC")
    .setUnit("{spans}")
    .build()

  val rpcSpansDropped: LongCounter = meter
    .counterBuilder("otel.debug.rpc.spans.dropped")
    .setDescription("Spans dropped on executor")
    .setUnit("{spans}")
    .build()

  // --- DriverSpanReceiver ---

  val driverReceiverQueueDepth: LongGauge = meter
    .gaugeBuilder("otel.debug.driver.receiver.queue.depth")
    .setDescription("DriverSpanReceiver queue fill")
    .setUnit("{spans}")
    .ofLongs()
    .build()

  val driverReceiverExportDuration: DoubleHistogram = meter
    .histogramBuilder("otel.debug.driver.receiver.export.duration")
    .setDescription("Driver→OTLP export latency")
    .setUnit("ms")
    .build()

  // --- Listener queue ---

  val listenerQueueDepth: LongGauge = meter
    .gaugeBuilder("otel.debug.listener.queue.depth")
    .setDescription("Listener event queue fill")
    .setUnit("{events}")
    .ofLongs()
    .build()

  val listenerEventsDropped: LongCounter = meter
    .counterBuilder("otel.debug.listener.events.dropped")
    .setDescription("Listener queue overflow drops")
    .setUnit("{events}")
    .build()

  val listenerEventsProcessed: LongCounter = meter
    .counterBuilder("otel.debug.listener.events.processed")
    .setDescription("Events processed")
    .setUnit("{events}")
    .build()
}
