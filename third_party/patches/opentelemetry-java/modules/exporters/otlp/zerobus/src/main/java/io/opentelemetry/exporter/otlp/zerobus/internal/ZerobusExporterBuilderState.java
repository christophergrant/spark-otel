/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import static io.opentelemetry.api.internal.Utils.checkArgument;
import static java.util.Objects.requireNonNull;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.metrics.MeterProvider;
import io.opentelemetry.exporter.internal.ExporterBuilderUtil;
import io.opentelemetry.sdk.common.InternalTelemetryVersion;
import io.opentelemetry.sdk.common.internal.StandardComponentId;
import java.net.URI;
import java.time.Duration;
import java.util.StringJoiner;
import java.util.function.Supplier;
import javax.annotation.Nullable;

public final class ZerobusExporterBuilderState {

  private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);
  private static final int DEFAULT_MAX_INFLIGHT_EXPORTS = 1024;

  @Nullable private URI serverEndpoint;
  @Nullable private URI workspaceEndpoint;
  @Nullable private String tableName;
  @Nullable private String clientId;
  @Nullable private String clientSecret;

  private Duration timeout = DEFAULT_TIMEOUT;
  private int maxInflightExports = DEFAULT_MAX_INFLIGHT_EXPORTS;
  private boolean recovery = true;
  private Supplier<MeterProvider> meterProviderSupplier =
      () -> GlobalOpenTelemetry.getMeterProvider();
  private InternalTelemetryVersion internalTelemetryVersion = InternalTelemetryVersion.LEGACY;

  public ZerobusExporterBuilderState copy() {
    ZerobusExporterBuilderState copy = new ZerobusExporterBuilderState();
    copy.serverEndpoint = serverEndpoint;
    copy.workspaceEndpoint = workspaceEndpoint;
    copy.tableName = tableName;
    copy.clientId = clientId;
    copy.clientSecret = clientSecret;
    copy.timeout = timeout;
    copy.maxInflightExports = maxInflightExports;
    copy.recovery = recovery;
    copy.meterProviderSupplier = meterProviderSupplier;
    copy.internalTelemetryVersion = internalTelemetryVersion;
    return copy;
  }

  public void setServerEndpoint(String endpoint) {
    serverEndpoint = ExporterBuilderUtil.validateEndpoint(requireNonNull(endpoint, "endpoint"));
  }

  public void setWorkspaceEndpoint(String endpoint) {
    workspaceEndpoint = ExporterBuilderUtil.validateEndpoint(requireNonNull(endpoint, "endpoint"));
  }

  public void setTableName(String tableName) {
    this.tableName = requireNonNull(tableName, "tableName");
  }

  public void setClientId(String clientId) {
    this.clientId = requireNonNull(clientId, "clientId");
  }

  public void setClientSecret(String clientSecret) {
    this.clientSecret = requireNonNull(clientSecret, "clientSecret");
  }

  public void setTimeout(Duration timeout) {
    requireNonNull(timeout, "timeout");
    checkArgument(!timeout.isNegative(), "timeout must be non-negative");
    this.timeout = timeout;
  }

  public void setMaxInflightExports(int maxInflightExports) {
    checkArgument(maxInflightExports > 0, "maxInflightExports must be positive");
    this.maxInflightExports = maxInflightExports;
  }

  public void setRecovery(boolean recovery) {
    this.recovery = recovery;
  }

  public void setMeterProvider(Supplier<MeterProvider> meterProviderSupplier) {
    this.meterProviderSupplier = requireNonNull(meterProviderSupplier, "meterProviderSupplier");
  }

  public void setInternalTelemetryVersion(InternalTelemetryVersion internalTelemetryVersion) {
    this.internalTelemetryVersion =
        requireNonNull(internalTelemetryVersion, "internalTelemetryVersion");
  }

  public Duration getTimeout() {
    return timeout;
  }

  public Supplier<MeterProvider> getMeterProviderSupplier() {
    return meterProviderSupplier;
  }

  public InternalTelemetryVersion getInternalTelemetryVersion() {
    return internalTelemetryVersion;
  }

  public ZerobusStreamKey buildStreamKey(StandardComponentId.ExporterType exporterType) {
    return new ZerobusStreamKey(
        exporterType,
        requireConfigured(serverEndpoint, "serverEndpoint"),
        requireConfigured(workspaceEndpoint, "workspaceEndpoint"),
        requireConfigured(tableName, "tableName"),
        requireConfigured(clientId, "clientId"),
        requireConfigured(clientSecret, "clientSecret"),
        maxInflightExports,
        recovery);
  }

  public String toString(boolean includePrefixAndSuffix) {
    StringJoiner joiner =
        includePrefixAndSuffix
            ? new StringJoiner(", ", "ZerobusExporterBuilder{", "}")
            : new StringJoiner(", ");
    joiner.add("serverEndpoint=" + serverEndpoint);
    joiner.add("workspaceEndpoint=" + workspaceEndpoint);
    joiner.add("tableName=" + tableName);
    joiner.add("clientId=" + (clientId == null ? null : "OBFUSCATED"));
    joiner.add("clientSecret=" + (clientSecret == null ? null : "OBFUSCATED"));
    joiner.add("timeoutNanos=" + timeout.toNanos());
    joiner.add("maxInflightExports=" + maxInflightExports);
    joiner.add("recovery=" + recovery);
    joiner.add("internalTelemetrySchemaVersion=" + internalTelemetryVersion);
    return joiner.toString();
  }

  @Override
  public String toString() {
    return toString(true);
  }

  private static <T> T requireConfigured(@Nullable T value, String fieldName) {
    if (value == null) {
      throw new IllegalStateException(fieldName + " must be configured");
    }
    return value;
  }
}
