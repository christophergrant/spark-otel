/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.metrics;

import static io.opentelemetry.api.internal.Utils.checkArgument;
import static java.util.Objects.requireNonNull;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import io.opentelemetry.api.metrics.MeterProvider;
import io.opentelemetry.exporter.otlp.zerobus.internal.ProductionZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterSupport;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.exporter.otlp.zerobus.internal.proto.MetricPointRow;
import io.opentelemetry.sdk.common.InternalTelemetryVersion;
import io.opentelemetry.sdk.common.export.MemoryMode;
import io.opentelemetry.sdk.common.internal.StandardComponentId;
import io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector;
import io.opentelemetry.sdk.metrics.export.DefaultAggregationSelector;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Builder utility for {@link OtlpZerobusMetricExporter}. */
public final class OtlpZerobusMetricExporterBuilder {

  private static final StandardComponentId.ExporterType EXPORTER_TYPE =
      StandardComponentId.ExporterType.OTLP_ZEROBUS_METRIC_EXPORTER;
  private static final DescriptorProto REQUEST_DESCRIPTOR =
      MetricPointRow.getDescriptor().toProto();
  private static final MemoryMode DEFAULT_MEMORY_MODE = MemoryMode.REUSABLE_DATA;
  private static final AggregationTemporalitySelector DEFAULT_AGGREGATION_TEMPORALITY_SELECTOR =
      AggregationTemporalitySelector.alwaysCumulative();

  final ZerobusExporterBuilderState state;
  private final ZerobusSharedStreamRegistry registry;
  private final ZerobusBackendFactory backendFactory;
  private AggregationTemporalitySelector aggregationTemporalitySelector;
  private DefaultAggregationSelector defaultAggregationSelector;
  private MemoryMode memoryMode;

  OtlpZerobusMetricExporterBuilder(
      ZerobusExporterBuilderState state,
      AggregationTemporalitySelector aggregationTemporalitySelector,
      DefaultAggregationSelector defaultAggregationSelector,
      MemoryMode memoryMode,
      ZerobusSharedStreamRegistry registry,
      ZerobusBackendFactory backendFactory) {
    this.state = state;
    this.aggregationTemporalitySelector = aggregationTemporalitySelector;
    this.defaultAggregationSelector = defaultAggregationSelector;
    this.memoryMode = memoryMode;
    this.registry = registry;
    this.backendFactory = backendFactory;
  }

  OtlpZerobusMetricExporterBuilder() {
    this(
        new ZerobusExporterBuilderState(),
        DEFAULT_AGGREGATION_TEMPORALITY_SELECTOR,
        DefaultAggregationSelector.getDefault(),
        DEFAULT_MEMORY_MODE,
        ZerobusSharedStreamRegistry.INSTANCE,
        ProductionZerobusBackendFactory.INSTANCE);
  }

  public OtlpZerobusMetricExporterBuilder setServerEndpoint(String endpoint) {
    state.setServerEndpoint(endpoint);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setWorkspaceEndpoint(String endpoint) {
    state.setWorkspaceEndpoint(endpoint);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setTableName(String tableName) {
    state.setTableName(tableName);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setClientId(String clientId) {
    state.setClientId(clientId);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setClientSecret(String clientSecret) {
    state.setClientSecret(clientSecret);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setTimeout(long timeout, TimeUnit unit) {
    requireNonNull(unit, "unit");
    checkArgument(timeout >= 0, "timeout must be non-negative");
    return setTimeout(Duration.ofNanos(unit.toNanos(timeout)));
  }

  public OtlpZerobusMetricExporterBuilder setTimeout(Duration timeout) {
    state.setTimeout(timeout);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setMaxInflightExports(int maxInflightExports) {
    state.setMaxInflightExports(maxInflightExports);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setRecovery(boolean recovery) {
    state.setRecovery(recovery);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setMeterProvider(MeterProvider meterProvider) {
    requireNonNull(meterProvider, "meterProvider");
    return setMeterProvider(() -> meterProvider);
  }

  public OtlpZerobusMetricExporterBuilder setMeterProvider(
      Supplier<MeterProvider> meterProviderSupplier) {
    state.setMeterProvider(meterProviderSupplier);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setInternalTelemetryVersion(
      InternalTelemetryVersion schemaVersion) {
    state.setInternalTelemetryVersion(schemaVersion);
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setAggregationTemporalitySelector(
      AggregationTemporalitySelector aggregationTemporalitySelector) {
    this.aggregationTemporalitySelector =
        requireNonNull(aggregationTemporalitySelector, "aggregationTemporalitySelector");
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setDefaultAggregationSelector(
      DefaultAggregationSelector defaultAggregationSelector) {
    this.defaultAggregationSelector =
        requireNonNull(defaultAggregationSelector, "defaultAggregationSelector");
    return this;
  }

  public OtlpZerobusMetricExporterBuilder setMemoryMode(MemoryMode memoryMode) {
    this.memoryMode = requireNonNull(memoryMode, "memoryMode");
    return this;
  }

  public OtlpZerobusMetricExporter build() {
    ZerobusExporterBuilderState config = state.copy();
    ZerobusExporterSupport exporterSupport =
        new ZerobusExporterSupport(
            EXPORTER_TYPE,
            config.getTimeout(),
            registry.acquire(
                config.buildStreamKey(EXPORTER_TYPE), REQUEST_DESCRIPTOR, backendFactory),
            config);
    return new OtlpZerobusMetricExporter(
        config,
        aggregationTemporalitySelector,
        defaultAggregationSelector,
        memoryMode,
        registry,
        backendFactory,
        exporterSupport);
  }
}
