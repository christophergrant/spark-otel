/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.logs;

import static java.util.Collections.singleton;
import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.exporter.otlp.testing.internal.FakeTelemetryUtil;
import io.opentelemetry.exporter.otlp.zerobus.internal.TestZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.exporter.otlp.zerobus.internal.proto.LogRecordRow;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class OtlpZerobusLogRecordExporterTest {

  @Test
  void exportsLogPayloadToZerobus() throws Exception {
    TestZerobusBackendFactory backendFactory = new TestZerobusBackendFactory();
    OtlpZerobusLogRecordExporter exporter = configuredBuilder(backendFactory).build();

    LogRecordData log = FakeTelemetryUtil.generateFakeLogRecordData();
    CompletableResultCode result = exporter.export(singleton(log));
    backendFactory.ackAll();
    result.join(1, TimeUnit.SECONDS);

    assertThat(result.isSuccess()).isTrue();
    LogRecordRow row = LogRecordRow.parseFrom(backendFactory.getLastPayload());
    assertThat(row.getBody()).isEqualTo("log body");
    assertThat(row.getSeverityText()).isEqualTo("INFO");
    assertThat(row.getAttributesMap()).containsEntry("key", "value");
    assertThat(row.getInstrumentationScope().getName()).isEqualTo("testLib");

    exporter.close();
  }

  private static OtlpZerobusLogRecordExporterBuilder configuredBuilder(
      TestZerobusBackendFactory backendFactory) {
    OtlpZerobusLogRecordExporterBuilder builder =
        new OtlpZerobusLogRecordExporterBuilder(
            new ZerobusExporterBuilderState(),
            io.opentelemetry.sdk.common.export.MemoryMode.REUSABLE_DATA,
            new ZerobusSharedStreamRegistry(),
            backendFactory);
    return builder
        .setServerEndpoint("https://server.example")
        .setWorkspaceEndpoint("https://workspace.example")
        .setTableName("catalog.schema.logs")
        .setClientId("client-id")
        .setClientSecret("client-secret");
  }
}
