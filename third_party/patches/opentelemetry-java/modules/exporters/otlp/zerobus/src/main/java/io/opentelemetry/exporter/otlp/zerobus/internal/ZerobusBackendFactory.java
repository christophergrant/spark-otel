/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import com.databricks.zerobus.AckCallback;
import com.google.protobuf.DescriptorProtos.DescriptorProto;

public interface ZerobusBackendFactory {

  ZerobusBackend create(
      ZerobusStreamKey streamKey, DescriptorProto descriptorProto, AckCallback ackCallback);
}
