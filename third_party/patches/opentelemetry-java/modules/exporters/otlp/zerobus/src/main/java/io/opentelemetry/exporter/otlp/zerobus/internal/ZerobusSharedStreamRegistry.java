/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import io.opentelemetry.sdk.common.CompletableResultCode;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ZerobusSharedStreamRegistry {

  public static final ZerobusSharedStreamRegistry INSTANCE = new ZerobusSharedStreamRegistry();

  private final Map<ZerobusStreamKey, Entry> entries = new HashMap<>();

  public SharedStreamHandle acquire(
      ZerobusStreamKey streamKey, DescriptorProto descriptorProto, ZerobusBackendFactory factory) {
    synchronized (entries) {
      Entry entry = entries.get(streamKey);
      if (entry == null) {
        entry = new Entry(new SharedZerobusSignalStream(streamKey, descriptorProto, factory));
        entries.put(streamKey, entry);
      }
      entry.refCount++;
      return new SharedStreamHandle(this, streamKey, entry.stream);
    }
  }

  private CompletableResultCode release(
      ZerobusStreamKey streamKey, SharedZerobusSignalStream stream) {
    SharedZerobusSignalStream streamToClose = null;
    synchronized (entries) {
      Entry entry = entries.get(streamKey);
      if (entry == null) {
        return CompletableResultCode.ofSuccess();
      }
      entry.refCount--;
      if (entry.refCount == 0) {
        entries.remove(streamKey);
        streamToClose = stream;
      }
    }
    if (streamToClose == null) {
      return CompletableResultCode.ofSuccess();
    }
    try {
      streamToClose.close();
      return CompletableResultCode.ofSuccess();
    } catch (Throwable t) {
      return CompletableResultCode.ofExceptionalFailure(t);
    }
  }

  public static final class SharedStreamHandle {
    private final ZerobusSharedStreamRegistry registry;
    private final ZerobusStreamKey streamKey;
    private final SharedZerobusSignalStream stream;
    private final AtomicBoolean released = new AtomicBoolean();

    private SharedStreamHandle(
        ZerobusSharedStreamRegistry registry,
        ZerobusStreamKey streamKey,
        SharedZerobusSignalStream stream) {
      this.registry = registry;
      this.streamKey = streamKey;
      this.stream = stream;
    }

    public CompletableResultCode submit(byte[] payload, java.time.Duration timeout) {
      return stream.submit(payload, timeout);
    }

    public CompletableResultCode flush() {
      try {
        stream.flush();
        return CompletableResultCode.ofSuccess();
      } catch (Throwable t) {
        return CompletableResultCode.ofExceptionalFailure(t);
      }
    }

    public CompletableResultCode release() {
      if (!released.compareAndSet(false, true)) {
        return CompletableResultCode.ofSuccess();
      }
      return registry.release(streamKey, stream);
    }
  }

  private static final class Entry {
    private final SharedZerobusSignalStream stream;
    private int refCount;

    private Entry(SharedZerobusSignalStream stream) {
      this.stream = stream;
    }
  }
}
