package com.databrickslabs.otel.spark.testutil

import com.databrickslabs.otel.spark.OtelSetup
import io.opentelemetry.sdk.logs.SdkLoggerProvider
import io.opentelemetry.sdk.logs.`export`.SimpleLogRecordProcessor
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.{InMemoryLogRecordExporter, InMemoryMetricReader, InMemorySpanExporter}
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.`export`.SimpleSpanProcessor

class InMemoryOtel {
  val spanExporter: InMemorySpanExporter = InMemorySpanExporter.create()
  val metricReader: InMemoryMetricReader = InMemoryMetricReader.create()
  val logExporter: InMemoryLogRecordExporter = InMemoryLogRecordExporter.create()

  private val tracerProvider: SdkTracerProvider = SdkTracerProvider
    .builder()
    .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
    .build()

  private val meterProvider: SdkMeterProvider = SdkMeterProvider
    .builder()
    .registerMetricReader(metricReader)
    .build()

  private val loggerProvider: SdkLoggerProvider = SdkLoggerProvider
    .builder()
    .addLogRecordProcessor(SimpleLogRecordProcessor.create(logExporter))
    .build()

  val setup: OtelSetup = OtelSetup.forTesting(tracerProvider, meterProvider, loggerProvider)

  def reset(): Unit = {
    spanExporter.reset()
    logExporter.reset()
    metricReader.collectAllMetrics() // drain metrics so next collection starts fresh
  }
}
