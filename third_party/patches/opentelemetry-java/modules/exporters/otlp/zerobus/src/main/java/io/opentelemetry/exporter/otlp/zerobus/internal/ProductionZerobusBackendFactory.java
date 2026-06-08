/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import com.databricks.zerobus.AckCallback;
import com.google.protobuf.DescriptorProtos.DescriptorProto;

public enum ProductionZerobusBackendFactory implements ZerobusBackendFactory {
  INSTANCE;

  @Override
  public ZerobusBackend create(
      ZerobusStreamKey streamKey, DescriptorProto descriptorProto, AckCallback ackCallback) {
    return new ProductionZerobusBackend(streamKey, descriptorProto, ackCallback);
  }
}
