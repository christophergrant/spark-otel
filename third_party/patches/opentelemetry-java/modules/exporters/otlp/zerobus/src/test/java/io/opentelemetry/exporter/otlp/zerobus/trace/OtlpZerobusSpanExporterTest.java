/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.trace;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.opentelemetry.exporter.otlp.testing.internal.FakeTelemetryUtil;
import io.opentelemetry.exporter.otlp.zerobus.internal.TestZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.exporter.otlp.zerobus.internal.proto.TraceSpanRow;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class OtlpZerobusSpanExporterTest {

  @Test
  void buildRequiresZerobusConfiguration() {
    OtlpZerobusSpanExporterBuilder builder =
        new OtlpZerobusSpanExporterBuilder(
            new ZerobusExporterBuilderState(),
            io.opentelemetry.sdk.common.export.MemoryMode.REUSABLE_DATA,
            new ZerobusSharedStreamRegistry(),
            new TestZerobusBackendFactory());

    assertThrows(IllegalStateException.class, builder::build);
  }

  @Test
  void exportsTracePayloadToZerobus() throws Exception {
    TestZerobusBackendFactory backendFactory = new TestZerobusBackendFactory();
    OtlpZerobusSpanExporter exporter = configuredBuilder(backendFactory).build();

    SpanData firstSpan = FakeTelemetryUtil.generateFakeSpanData();
    SpanData secondSpan = FakeTelemetryUtil.generateFakeSpanData();
    CompletableResultCode result = exporter.export(Arrays.asList(firstSpan, secondSpan));
    backendFactory.ackAll();
    result.join(1, TimeUnit.SECONDS);

    assertThat(result.isSuccess()).isTrue();
    assertThat(backendFactory.getPayloadCount()).isEqualTo(2);
    TraceSpanRow row = TraceSpanRow.parseFrom(backendFactory.getPayloads().get(0));
    assertThat(row.getName()).isEqualTo("GET /api/endpoint");
    assertThat(row.getKind()).isEqualTo("SERVER");
    assertThat(row.getResource()).isNotNull();
    assertThat(row.getInstrumentationScope().getName()).isEqualTo("testLib");

    exporter.close();
  }

  private static OtlpZerobusSpanExporterBuilder configuredBuilder(
      TestZerobusBackendFactory backendFactory) {
    OtlpZerobusSpanExporterBuilder builder =
        new OtlpZerobusSpanExporterBuilder(
            new ZerobusExporterBuilderState(),
            io.opentelemetry.sdk.common.export.MemoryMode.REUSABLE_DATA,
            new ZerobusSharedStreamRegistry(),
            backendFactory);
    return builder
        .setServerEndpoint("https://server.example")
        .setWorkspaceEndpoint("https://workspace.example")
        .setTableName("catalog.schema.traces")
        .setClientId("client-id")
        .setClientSecret("client-secret");
  }
}
