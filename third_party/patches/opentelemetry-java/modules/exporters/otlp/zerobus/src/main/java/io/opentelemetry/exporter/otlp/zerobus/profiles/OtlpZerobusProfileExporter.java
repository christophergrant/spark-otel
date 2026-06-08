/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.profiles;

import io.opentelemetry.exporter.otlp.profiles.ProfileData;
import io.opentelemetry.exporter.otlp.profiles.ProfileExporter;
import io.opentelemetry.exporter.otlp.profiles.ProfilesRequestMarshaler;
import io.opentelemetry.exporter.otlp.zerobus.internal.MarshalerEncoding;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterSupport;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.export.MemoryMode;
import java.util.Collection;
import java.util.StringJoiner;
import javax.annotation.concurrent.ThreadSafe;

/** Exports OTLP profile requests over Zerobus. */
@ThreadSafe
public final class OtlpZerobusProfileExporter implements ProfileExporter {

  private final ZerobusExporterBuilderState builderState;
  private final MemoryMode memoryMode;
  private final ZerobusSharedStreamRegistry registry;
  private final ZerobusBackendFactory backendFactory;
  private final ZerobusExporterSupport delegate;

  public static OtlpZerobusProfilesExporterBuilder builder() {
    return new OtlpZerobusProfilesExporterBuilder();
  }

  OtlpZerobusProfileExporter(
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

  public OtlpZerobusProfilesExporterBuilder toBuilder() {
    return new OtlpZerobusProfilesExporterBuilder(
        builderState.copy(), memoryMode, registry, backendFactory);
  }

  @Override
  public CompletableResultCode export(Collection<ProfileData> profiles) {
    return delegate.export(
        profiles.size(),
        consumer ->
            consumer.accept(
                MarshalerEncoding.toByteArray(ProfilesRequestMarshaler.create(profiles))));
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
    StringJoiner joiner = new StringJoiner(", ", "OtlpZerobusProfileExporter{", "}");
    joiner.add(builderState.toString(false));
    joiner.add("memoryMode=" + memoryMode);
    return joiner.toString();
  }
}
