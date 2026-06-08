/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import com.databricks.zerobus.AckCallback;
import com.databricks.zerobus.StreamConfigurationOptions;
import com.databricks.zerobus.ZerobusProtoStream;
import com.databricks.zerobus.ZerobusSdk;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import java.util.Objects;

final class ProductionZerobusBackend implements ZerobusBackend {

  private final ZerobusStreamKey streamKey;
  private final DescriptorProto descriptorProto;
  private final AckCallback ackCallback;

  private ZerobusSdk sdk;
  private ZerobusProtoStream stream;
  private boolean closed;

  ProductionZerobusBackend(
      ZerobusStreamKey streamKey, DescriptorProto descriptorProto, AckCallback ackCallback) {
    this.streamKey = streamKey;
    this.descriptorProto = descriptorProto;
    this.ackCallback = ackCallback;
  }

  @Override
  public synchronized long ingest(byte[] payload) throws Exception {
    ensureStream();
    try {
      return stream.ingestRecordOffset(payload);
    } catch (Exception e) {
      if (stream != null && stream.isClosed()) {
        recreateStream();
        return stream.ingestRecordOffset(payload);
      }
      throw e;
    }
  }

  @Override
  public synchronized void flush() throws Exception {
    if (closed || stream == null) {
      return;
    }
    if (stream.isClosed()) {
      recreateStream();
    }
    stream.flush();
  }

  @Override
  public synchronized void close() throws Exception {
    if (closed) {
      return;
    }
    closed = true;
    Exception closeException = null;
    if (stream != null) {
      try {
        stream.close();
      } catch (Exception e) {
        closeException = e;
      } finally {
        stream = null;
      }
    }
    if (sdk != null) {
      try {
        sdk.close();
      } catch (Exception e) {
        if (closeException == null) {
          closeException = e;
        } else {
          closeException.addSuppressed(e);
        }
      } finally {
        sdk = null;
      }
    }
    if (closeException != null) {
      throw closeException;
    }
  }

  private void ensureStream() throws Exception {
    if (closed) {
      throw new IllegalStateException("Zerobus backend has been closed");
    }
    if (sdk == null) {
      sdk =
          new ZerobusSdk(
              streamKey.getServerEndpoint().toString(),
              streamKey.getWorkspaceEndpoint().toString());
    }
    if (stream == null) {
      stream =
          sdk.createProtoStream(
                  streamKey.getTableName(),
                  descriptorProto,
                  streamKey.getClientId(),
                  streamKey.getClientSecret(),
                  StreamConfigurationOptions.builder()
                      .setMaxInflightRecords(streamKey.getMaxInflightExports())
                      .setRecovery(streamKey.isRecovery())
                      .setAckCallback(ackCallback)
                      .build())
              .join();
    } else if (stream.isClosed()) {
      recreateStream();
    }
  }

  private void recreateStream() throws Exception {
    ensureSdk();
    if (stream == null) {
      stream =
          sdk.createProtoStream(
                  streamKey.getTableName(),
                  descriptorProto,
                  streamKey.getClientId(),
                  streamKey.getClientSecret(),
                  StreamConfigurationOptions.builder()
                      .setMaxInflightRecords(streamKey.getMaxInflightExports())
                      .setRecovery(streamKey.isRecovery())
                      .setAckCallback(ackCallback)
                      .build())
              .join();
      return;
    }
    if (!stream.isClosed()) {
      stream.close();
    }
    stream = sdk.recreateStream(stream).join();
  }

  private void ensureSdk() {
    if (closed) {
      throw new IllegalStateException("Zerobus backend has been closed");
    }
    if (sdk == null) {
      sdk =
          new ZerobusSdk(
              streamKey.getServerEndpoint().toString(),
              streamKey.getWorkspaceEndpoint().toString());
    }
    Objects.requireNonNull(sdk, "sdk");
  }
}
