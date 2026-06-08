/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.exporter.otlp.zerobus.internal.proto.TraceSpanRow;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.internal.StandardComponentId;
import java.net.URI;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class SharedZerobusSignalStreamTest {

  private static final com.google.protobuf.DescriptorProtos.DescriptorProto DESCRIPTOR =
      TraceSpanRow.getDescriptor().toProto();

  @Test
  void reusesSharedStreamAndClosesOnLastRelease() {
    ZerobusSharedStreamRegistry registry = new ZerobusSharedStreamRegistry();
    TestZerobusBackendFactory factory = new TestZerobusBackendFactory();
    ZerobusStreamKey key = newStreamKey(2);

    ZerobusSharedStreamRegistry.SharedStreamHandle handle1 =
        registry.acquire(key, DESCRIPTOR, factory);
    ZerobusSharedStreamRegistry.SharedStreamHandle handle2 =
        registry.acquire(key, DESCRIPTOR, factory);

    assertThat(factory.getCreateCount()).isEqualTo(1);

    handle1.release();
    assertThat(factory.getCloseCount()).isZero();

    handle2.release();
    assertThat(factory.getCloseCount()).isEqualTo(1);
  }

  @Test
  void completesPendingExportsFromAckAndErrorCallbacks() {
    ZerobusSharedStreamRegistry registry = new ZerobusSharedStreamRegistry();
    TestZerobusBackendFactory factory = new TestZerobusBackendFactory();
    ZerobusSharedStreamRegistry.SharedStreamHandle handle =
        registry.acquire(newStreamKey(2), DESCRIPTOR, factory);

    CompletableResultCode first = handle.submit(new byte[] {1}, Duration.ofMillis(10));
    CompletableResultCode second = handle.submit(new byte[] {2}, Duration.ofMillis(10));

    factory.fail(1, "boom");
    factory.ack(2);

    first.join(1, java.util.concurrent.TimeUnit.SECONDS);
    second.join(1, java.util.concurrent.TimeUnit.SECONDS);

    assertThat(first.isSuccess()).isFalse();
    assertThat(first.getFailureThrowable()).hasMessageContaining("boom");
    assertThat(second.isSuccess()).isTrue();
    handle.release();
  }

  @Test
  void enforcesBoundedInflightCapacity() {
    ZerobusSharedStreamRegistry registry = new ZerobusSharedStreamRegistry();
    TestZerobusBackendFactory factory = new TestZerobusBackendFactory();
    ZerobusSharedStreamRegistry.SharedStreamHandle handle =
        registry.acquire(newStreamKey(1), DESCRIPTOR, factory);

    CompletableResultCode first = handle.submit(new byte[] {1}, Duration.ofSeconds(1));
    CompletableResultCode second = handle.submit(new byte[] {2}, Duration.ofMillis(1));

    second.join(1, java.util.concurrent.TimeUnit.SECONDS);
    assertThat(second.isSuccess()).isFalse();
    assertThat(second.getFailureThrowable()).hasMessageContaining("capacity");

    factory.ack(1);
    first.join(1, java.util.concurrent.TimeUnit.SECONDS);
    assertThat(first.isSuccess()).isTrue();
    handle.release();
  }

  private static ZerobusStreamKey newStreamKey(int maxInflight) {
    return new ZerobusStreamKey(
        StandardComponentId.ExporterType.OTLP_ZEROBUS_SPAN_EXPORTER,
        URI.create("https://server.example"),
        URI.create("https://workspace.example"),
        "catalog.schema.traces",
        "client-id",
        "client-secret",
        maxInflight,
        true);
  }
}
