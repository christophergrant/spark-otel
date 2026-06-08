/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.metrics;

import io.opentelemetry.exporter.otlp.zerobus.internal.DatabricksMetricRowSerializer;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterSupport;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.export.MemoryMode;
import io.opentelemetry.sdk.metrics.Aggregation;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector;
import io.opentelemetry.sdk.metrics.export.DefaultAggregationSelector;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import java.util.Collection;
import java.util.StringJoiner;
import javax.annotation.concurrent.ThreadSafe;

/** Exports Databricks metric rows over Zerobus. */
@ThreadSafe
public final class OtlpZerobusMetricExporter implements MetricExporter {

  private final ZerobusExporterBuilderState builderState;
  private final AggregationTemporalitySelector aggregationTemporalitySelector;
  private final DefaultAggregationSelector defaultAggregationSelector;
  private final MemoryMode memoryMode;
  private final ZerobusSharedStreamRegistry registry;
  private final ZerobusBackendFactory backendFactory;
  private final ZerobusExporterSupport delegate;

  public static OtlpZerobusMetricExporterBuilder builder() {
    return new OtlpZerobusMetricExporterBuilder();
  }

  OtlpZerobusMetricExporter(
      ZerobusExporterBuilderState builderState,
      AggregationTemporalitySelector aggregationTemporalitySelector,
      DefaultAggregationSelector defaultAggregationSelector,
      MemoryMode memoryMode,
      ZerobusSharedStreamRegistry registry,
      ZerobusBackendFactory backendFactory,
      ZerobusExporterSupport delegate) {
    this.builderState = builderState;
    this.aggregationTemporalitySelector = aggregationTemporalitySelector;
    this.defaultAggregationSelector = defaultAggregationSelector;
    this.memoryMode = memoryMode;
    this.registry = registry;
    this.backendFactory = backendFactory;
    this.delegate = delegate;
  }

  public OtlpZerobusMetricExporterBuilder toBuilder() {
    return new OtlpZerobusMetricExporterBuilder(
        builderState.copy(),
        aggregationTemporalitySelector,
        defaultAggregationSelector,
        memoryMode,
        registry,
        backendFactory);
  }

  @Override
  public AggregationTemporality getAggregationTemporality(InstrumentType instrumentType) {
    return aggregationTemporalitySelector.getAggregationTemporality(instrumentType);
  }

  @Override
  public Aggregation getDefaultAggregation(InstrumentType instrumentType) {
    return defaultAggregationSelector.getDefaultAggregation(instrumentType);
  }

  @Override
  public MemoryMode getMemoryMode() {
    return memoryMode;
  }

  @Override
  public CompletableResultCode export(Collection<MetricData> metrics) {
    return delegate.export(
        metrics.size(), consumer -> DatabricksMetricRowSerializer.write(metrics, consumer));
  }

  @Override
  public CompletableResultCode flush() {
    return delegate.flush();
  }

  @Override
  public CompletableResultCode shutdown() {
    return delegate.shutdown();
  }

  @Override
  public String toString() {
    StringJoiner joiner = new StringJoiner(", ", "OtlpZerobusMetricExporter{", "}");
    joiner.add(builderState.toString(false));
    joiner.add(
        "aggregationTemporalitySelector="
            + AggregationTemporalitySelector.asString(aggregationTemporalitySelector));
    joiner.add(
        "defaultAggregationSelector="
            + DefaultAggregationSelector.asString(defaultAggregationSelector));
    joiner.add("memoryMode=" + memoryMode);
    return joiner.toString();
  }
}
