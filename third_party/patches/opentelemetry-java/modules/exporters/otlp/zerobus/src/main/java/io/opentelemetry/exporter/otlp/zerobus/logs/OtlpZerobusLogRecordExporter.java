/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.logs;

import io.opentelemetry.exporter.otlp.zerobus.internal.DatabricksLogRowSerializer;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterSupport;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.export.MemoryMode;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import java.util.Collection;
import java.util.StringJoiner;
import javax.annotation.concurrent.ThreadSafe;

/** Exports Databricks log rows over Zerobus. */
@ThreadSafe
public final class OtlpZerobusLogRecordExporter implements LogRecordExporter {

  private final ZerobusExporterBuilderState builderState;
  private final MemoryMode memoryMode;
  private final ZerobusSharedStreamRegistry registry;
  private final ZerobusBackendFactory backendFactory;
  private final ZerobusExporterSupport delegate;

  public static OtlpZerobusLogRecordExporterBuilder builder() {
    return new OtlpZerobusLogRecordExporterBuilder();
  }

  OtlpZerobusLogRecordExporter(
      ZerobusExporterBuilderState builderState,
      MemoryMode memoryMode,
      ZerobusSharedStreamRegistry registry,
      ZerobusBackendFactory backendFactory,
      ZerobusExporterSupport delegate) {
    this.builderState = builderState;
    this.memoryMode = memoryMode;
    this.registry = registry;
    this.backendFactory = backendFactory;
    this.delegate = delegate;
  }

  public OtlpZerobusLogRecordExporterBuilder toBuilder() {
    return new OtlpZerobusLogRecordExporterBuilder(
        builderState.copy(), memoryMode, registry, backendFactory);
  }

  @Override
  public CompletableResultCode export(Collection<LogRecordData> logs) {
    return delegate.export(
        logs.size(), consumer -> DatabricksLogRowSerializer.write(logs, consumer));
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
    StringJoiner joiner = new StringJoiner(", ", "OtlpZerobusLogRecordExporter{", "}");
    joiner.add(builderState.toString(false));
    joiner.add("memoryMode=" + memoryMode);
    return joiner.toString();
  }
}
