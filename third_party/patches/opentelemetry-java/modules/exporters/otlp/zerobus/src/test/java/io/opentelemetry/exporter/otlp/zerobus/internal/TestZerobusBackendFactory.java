/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import com.databricks.zerobus.AckCallback;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public final class TestZerobusBackendFactory implements ZerobusBackendFactory {

  private final AtomicInteger createCount = new AtomicInteger();
  private final AtomicInteger closeCount = new AtomicInteger();
  private final AtomicInteger flushCount = new AtomicInteger();
  private final AtomicLong lastOffset = new AtomicLong();
  private final List<Long> offsets = new ArrayList<>();
  private final List<byte[]> payloads = new ArrayList<>();

  private AckCallback ackCallback;
  private DescriptorProto lastDescriptorProto;

  @Override
  public synchronized ZerobusBackend create(
      ZerobusStreamKey streamKey, DescriptorProto descriptorProto, AckCallback ackCallback) {
    createCount.incrementAndGet();
    this.ackCallback = ackCallback;
    this.lastDescriptorProto = descriptorProto;
    return new ZerobusBackend() {
      private boolean closed;

      @Override
      public long ingest(byte[] payload) {
        if (closed) {
          throw new IllegalStateException("backend closed");
        }
        long offset = lastOffset.incrementAndGet();
        offsets.add(offset);
        payloads.add(payload);
        return offset;
      }

      @Override
      public void flush() {
        flushCount.incrementAndGet();
      }

      @Override
      public void close() {
        closed = true;
        closeCount.incrementAndGet();
      }
    };
  }

  public synchronized void ack(long offset) {
    ackCallback.onAck(offset);
  }

  public synchronized void fail(long offset, String message) {
    ackCallback.onError(offset, message);
  }

  public int getCreateCount() {
    return createCount.get();
  }

  public int getCloseCount() {
    return closeCount.get();
  }

  public int getFlushCount() {
    return flushCount.get();
  }

  public long getLastOffset() {
    return lastOffset.get();
  }

  public synchronized List<Long> getOffsets() {
    return new ArrayList<>(offsets);
  }

  public synchronized List<byte[]> getPayloads() {
    return Collections.unmodifiableList(new ArrayList<>(payloads));
  }

  public synchronized DescriptorProto getLastDescriptorProto() {
    return lastDescriptorProto;
  }

  public synchronized int getPayloadCount() {
    return payloads.size();
  }

  public synchronized byte[] getLastPayload() {
    return payloads.get(payloads.size() - 1);
  }

  public synchronized void ackAll() {
    for (long offset : offsets) {
      ackCallback.onAck(offset);
    }
  }
}
