/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.metrics;

import static java.util.Collections.singleton;
import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.exporter.otlp.testing.internal.FakeTelemetryUtil;
import io.opentelemetry.exporter.otlp.zerobus.internal.TestZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.exporter.otlp.zerobus.internal.proto.MetricPointRow;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.export.MemoryMode;
import io.opentelemetry.sdk.metrics.data.MetricData;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class OtlpZerobusMetricExporterTest {

  @Test
  void exportsMetricPayloadAndPreservesBuilderSettings() throws Exception {
    TestZerobusBackendFactory backendFactory = new TestZerobusBackendFactory();
    OtlpZerobusMetricExporter exporter =
        configuredBuilder(backendFactory).setMemoryMode(MemoryMode.IMMUTABLE_DATA).build();

    MetricData metric = FakeTelemetryUtil.generateFakeMetricData();
    CompletableResultCode result = exporter.export(singleton(metric));
    backendFactory.ackAll();
    result.join(1, TimeUnit.SECONDS);

    assertThat(result.isSuccess()).isTrue();
    MetricPointRow row = MetricPointRow.parseFrom(backendFactory.getLastPayload());
    assertThat(row.getMetricType()).isEqualTo("sum");
    assertThat(row.getSum().getValue()).isEqualTo(5.0);
    assertThat(row.getSum().getAttributesMap()).containsEntry("k", "v");
    assertThat(row.getInstrumentationScope().getName()).isEqualTo("testLib");
    assertThat(exporter.getMemoryMode()).isEqualTo(MemoryMode.IMMUTABLE_DATA);
    OtlpZerobusMetricExporter copy = exporter.toBuilder().build();
    assertThat(copy.getMemoryMode()).isEqualTo(MemoryMode.IMMUTABLE_DATA);
    copy.close();

    exporter.close();
  }

  private static OtlpZerobusMetricExporterBuilder configuredBuilder(
      TestZerobusBackendFactory backendFactory) {
    OtlpZerobusMetricExporterBuilder builder =
        new OtlpZerobusMetricExporterBuilder(
            new ZerobusExporterBuilderState(),
            io.opentelemetry.sdk.metrics.export.AggregationTemporalitySelector.alwaysCumulative(),
            io.opentelemetry.sdk.metrics.export.DefaultAggregationSelector.getDefault(),
            MemoryMode.REUSABLE_DATA,
            new ZerobusSharedStreamRegistry(),
            backendFactory);
    return builder
        .setServerEndpoint("https://server.example")
        .setWorkspaceEndpoint("https://workspace.example")
        .setTableName("catalog.schema.metrics")
        .setClientId("client-id")
        .setClientSecret("client-secret");
  }
}
