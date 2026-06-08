/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import io.opentelemetry.sdk.common.internal.StandardComponentId;
import java.net.URI;
import java.util.Objects;

public final class ZerobusStreamKey {

  private final StandardComponentId.ExporterType exporterType;
  private final URI serverEndpoint;
  private final URI workspaceEndpoint;
  private final String tableName;
  private final String clientId;
  private final String clientSecret;
  private final int maxInflightExports;
  private final boolean recovery;

  public ZerobusStreamKey(
      StandardComponentId.ExporterType exporterType,
      URI serverEndpoint,
      URI workspaceEndpoint,
      String tableName,
      String clientId,
      String clientSecret,
      int maxInflightExports,
      boolean recovery) {
    this.exporterType = exporterType;
    this.serverEndpoint = serverEndpoint;
    this.workspaceEndpoint = workspaceEndpoint;
    this.tableName = tableName;
    this.clientId = clientId;
    this.clientSecret = clientSecret;
    this.maxInflightExports = maxInflightExports;
    this.recovery = recovery;
  }

  public StandardComponentId.ExporterType getExporterType() {
    return exporterType;
  }

  public URI getServerEndpoint() {
    return serverEndpoint;
  }

  public URI getWorkspaceEndpoint() {
    return workspaceEndpoint;
  }

  public String getTableName() {
    return tableName;
  }

  public String getClientId() {
    return clientId;
  }

  public String getClientSecret() {
    return clientSecret;
  }

  public int getMaxInflightExports() {
    return maxInflightExports;
  }

  public boolean isRecovery() {
    return recovery;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof ZerobusStreamKey)) {
      return false;
    }
    ZerobusStreamKey that = (ZerobusStreamKey) o;
    return maxInflightExports == that.maxInflightExports
        && recovery == that.recovery
        && exporterType == that.exporterType
        && serverEndpoint.equals(that.serverEndpoint)
        && workspaceEndpoint.equals(that.workspaceEndpoint)
        && tableName.equals(that.tableName)
        && clientId.equals(that.clientId)
        && clientSecret.equals(that.clientSecret);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        exporterType,
        serverEndpoint,
        workspaceEndpoint,
        tableName,
        clientId,
        clientSecret,
        maxInflightExports,
        recovery);
  }
}
