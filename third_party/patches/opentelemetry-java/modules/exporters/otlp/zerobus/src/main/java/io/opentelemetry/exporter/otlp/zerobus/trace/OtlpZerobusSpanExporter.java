/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.trace;

import io.opentelemetry.exporter.otlp.zerobus.internal.DatabricksTraceRowSerializer;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterSupport;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.export.MemoryMode;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.util.Collection;
import java.util.StringJoiner;
import javax.annotation.concurrent.ThreadSafe;

/** Exports Databricks trace rows over Zerobus. */
@ThreadSafe
public final class OtlpZerobusSpanExporter implements SpanExporter {

  private final ZerobusExporterBuilderState builderState;
  private final MemoryMode memoryMode;
  private final ZerobusSharedStreamRegistry registry;
  private final ZerobusBackendFactory backendFactory;
  private final ZerobusExporterSupport delegate;

  public static OtlpZerobusSpanExporterBuilder builder() {
    return new OtlpZerobusSpanExporterBuilder();
  }

  OtlpZerobusSpanExporter(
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

  public OtlpZerobusSpanExporterBuilder toBuilder() {
    return new OtlpZerobusSpanExporterBuilder(
        builderState.copy(), memoryMode, registry, backendFactory);
  }

  @Override
  public CompletableResultCode export(Collection<SpanData> spans) {
    return delegate.export(
        spans.size(), consumer -> DatabricksTraceRowSerializer.write(spans, consumer));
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
    StringJoiner joiner = new StringJoiner(", ", "OtlpZerobusSpanExporter{", "}");
    joiner.add(builderState.toString(false));
    joiner.add("memoryMode=" + memoryMode);
    return joiner.toString();
  }
}
