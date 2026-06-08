/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import com.databricks.zerobus.AckCallback;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import io.opentelemetry.sdk.common.CompletableResultCode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class SharedZerobusSignalStream implements AckCallback {

  private final Semaphore permits;
  private final Object pendingLock = new Object();
  private final NavigableMap<Long, CompletableResultCode> pending = new TreeMap<>();
  private final TreeMap<Long, Throwable> earlyFailures = new TreeMap<>();
  private final ZerobusBackend backend;

  private long ackedUpTo = Long.MIN_VALUE;
  private boolean closed;

  SharedZerobusSignalStream(
      ZerobusStreamKey streamKey, DescriptorProto descriptorProto, ZerobusBackendFactory factory) {
    this.permits = new Semaphore(streamKey.getMaxInflightExports());
    this.backend = factory.create(streamKey, descriptorProto, this);
  }

  CompletableResultCode submit(byte[] payload, Duration timeout) {
    CompletableResultCode result = new CompletableResultCode();
    result.whenComplete(permits::release);

    boolean acquired;
    try {
      acquired = permits.tryAcquire(Math.max(0, timeout.toNanos()), TimeUnit.NANOSECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return result.failExceptionally(e);
    }
    if (!acquired) {
      return result.failExceptionally(
          new TimeoutException("Timed out waiting for Zerobus stream capacity"));
    }

    final long offset;
    try {
      offset = backend.ingest(payload);
    } catch (Throwable t) {
      return result.failExceptionally(t);
    }

    Throwable earlyFailure;
    boolean acked;
    synchronized (pendingLock) {
      if (closed) {
        return result.failExceptionally(new IllegalStateException("Zerobus stream is closed"));
      }
      earlyFailure = earlyFailures.remove(offset);
      acked = offset <= ackedUpTo;
      if (earlyFailure == null && !acked) {
        pending.put(offset, result);
      }
    }

    if (earlyFailure != null) {
      return result.failExceptionally(earlyFailure);
    }
    if (acked) {
      return result.succeed();
    }
    return result;
  }

  void flush() throws Exception {
    backend.flush();
  }

  void close() throws Exception {
    List<CompletableResultCode> toFail;
    synchronized (pendingLock) {
      if (closed) {
        return;
      }
      closed = true;
      toFail = new ArrayList<>(pending.values());
      pending.clear();
      earlyFailures.clear();
    }
    try {
      backend.close();
    } finally {
      for (CompletableResultCode result : toFail) {
        result.failExceptionally(new IllegalStateException("Zerobus stream closed"));
      }
    }
  }

  @Override
  public void onAck(long offsetId) {
    List<CompletableResultCode> toComplete = new ArrayList<>();
    synchronized (pendingLock) {
      ackedUpTo = Math.max(ackedUpTo, offsetId);
      NavigableMap<Long, CompletableResultCode> acknowledged = pending.headMap(offsetId, true);
      if (!acknowledged.isEmpty()) {
        toComplete.addAll(acknowledged.values());
        acknowledged.clear();
      }
    }
    for (CompletableResultCode result : toComplete) {
      result.succeed();
    }
  }

  @Override
  public void onError(long offsetId, String errorMessage) {
    CompletableResultCode toFail = null;
    synchronized (pendingLock) {
      toFail = pending.remove(offsetId);
      if (toFail == null) {
        earlyFailures.put(offsetId, new IllegalStateException(errorMessage));
      }
    }
    if (toFail != null) {
      toFail.failExceptionally(new IllegalStateException(errorMessage));
    }
  }
}
