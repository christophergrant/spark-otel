/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.logs;

import static io.opentelemetry.api.internal.Utils.checkArgument;
import static java.util.Objects.requireNonNull;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import io.opentelemetry.api.metrics.MeterProvider;
import io.opentelemetry.exporter.otlp.zerobus.internal.ProductionZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterSupport;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.exporter.otlp.zerobus.internal.proto.LogRecordRow;
import io.opentelemetry.sdk.common.InternalTelemetryVersion;
import io.opentelemetry.sdk.common.export.MemoryMode;
import io.opentelemetry.sdk.common.internal.StandardComponentId;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Builder utility for {@link OtlpZerobusLogRecordExporter}. */
public final class OtlpZerobusLogRecordExporterBuilder {

  private static final StandardComponentId.ExporterType EXPORTER_TYPE =
      StandardComponentId.ExporterType.OTLP_ZEROBUS_LOG_EXPORTER;
  private static final DescriptorProto REQUEST_DESCRIPTOR = LogRecordRow.getDescriptor().toProto();
  private static final MemoryMode DEFAULT_MEMORY_MODE = MemoryMode.REUSABLE_DATA;

  final ZerobusExporterBuilderState state;
  private final ZerobusSharedStreamRegistry registry;
  private final ZerobusBackendFactory backendFactory;
  private MemoryMode memoryMode;

  OtlpZerobusLogRecordExporterBuilder(
      ZerobusExporterBuilderState state,
      MemoryMode memoryMode,
      ZerobusSharedStreamRegistry registry,
      ZerobusBackendFactory backendFactory) {
    this.state = state;
    this.memoryMode = memoryMode;
    this.registry = registry;
    this.backendFactory = backendFactory;
  }

  OtlpZerobusLogRecordExporterBuilder() {
    this(
        new ZerobusExporterBuilderState(),
        DEFAULT_MEMORY_MODE,
        ZerobusSharedStreamRegistry.INSTANCE,
        ProductionZerobusBackendFactory.INSTANCE);
  }

  public OtlpZerobusLogRecordExporterBuilder setServerEndpoint(String endpoint) {
    state.setServerEndpoint(endpoint);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setWorkspaceEndpoint(String endpoint) {
    state.setWorkspaceEndpoint(endpoint);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setTableName(String tableName) {
    state.setTableName(tableName);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setClientId(String clientId) {
    state.setClientId(clientId);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setClientSecret(String clientSecret) {
    state.setClientSecret(clientSecret);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setTimeout(long timeout, TimeUnit unit) {
    requireNonNull(unit, "unit");
    checkArgument(timeout >= 0, "timeout must be non-negative");
    return setTimeout(Duration.ofNanos(unit.toNanos(timeout)));
  }

  public OtlpZerobusLogRecordExporterBuilder setTimeout(Duration timeout) {
    state.setTimeout(timeout);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setMaxInflightExports(int maxInflightExports) {
    state.setMaxInflightExports(maxInflightExports);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setRecovery(boolean recovery) {
    state.setRecovery(recovery);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setMeterProvider(MeterProvider meterProvider) {
    requireNonNull(meterProvider, "meterProvider");
    return setMeterProvider(() -> meterProvider);
  }

  public OtlpZerobusLogRecordExporterBuilder setMeterProvider(
      Supplier<MeterProvider> meterProviderSupplier) {
    state.setMeterProvider(meterProviderSupplier);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setInternalTelemetryVersion(
      InternalTelemetryVersion schemaVersion) {
    state.setInternalTelemetryVersion(schemaVersion);
    return this;
  }

  public OtlpZerobusLogRecordExporterBuilder setMemoryMode(MemoryMode memoryMode) {
    this.memoryMode = requireNonNull(memoryMode, "memoryMode");
    return this;
  }

  public OtlpZerobusLogRecordExporter build() {
    ZerobusExporterBuilderState config = state.copy();
    ZerobusExporterSupport exporterSupport =
        new ZerobusExporterSupport(
            EXPORTER_TYPE,
            config.getTimeout(),
            registry.acquire(
                config.buildStreamKey(EXPORTER_TYPE), REQUEST_DESCRIPTOR, backendFactory),
            config);
    return new OtlpZerobusLogRecordExporter(
        config, memoryMode, registry, backendFactory, exporterSupport);
  }
}
