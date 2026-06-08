/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.profiles;

import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.exporter.otlp.internal.data.ImmutableProfileData;
import io.opentelemetry.exporter.otlp.internal.data.ImmutableProfileDictionaryData;
import io.opentelemetry.exporter.otlp.internal.data.ImmutableValueTypeData;
import io.opentelemetry.exporter.otlp.profiles.ProfileData;
import io.opentelemetry.exporter.otlp.zerobus.internal.TestZerobusBackendFactory;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusExporterBuilderState;
import io.opentelemetry.exporter.otlp.zerobus.internal.ZerobusSharedStreamRegistry;
import io.opentelemetry.proto.collector.profiles.v1development.ExportProfilesServiceRequest;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.InstrumentationScopeInfo;
import io.opentelemetry.sdk.resources.Resource;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class OtlpZerobusProfileExporterTest {

  private static final InstrumentationScopeInfo SCOPE_INFO =
      InstrumentationScopeInfo.builder("testLib")
          .setVersion("1.0")
          .setSchemaUrl("http://url")
          .build();

  @Test
  void buildRequiresZerobusConfiguration() {
    OtlpZerobusProfilesExporterBuilder builder =
        new OtlpZerobusProfilesExporterBuilder(
            new ZerobusExporterBuilderState(),
            io.opentelemetry.sdk.common.export.MemoryMode.REUSABLE_DATA,
            new ZerobusSharedStreamRegistry(),
            new TestZerobusBackendFactory());

    assertThrows(IllegalStateException.class, builder::build);
  }

  @Test
  void exportsProfilesPayloadToZerobus() throws Exception {
    TestZerobusBackendFactory backendFactory = new TestZerobusBackendFactory();
    OtlpZerobusProfileExporter exporter = configuredBuilder(backendFactory).build();

    CompletableResultCode result = exporter.export(singletonList(generateFakeProfileData()));
    backendFactory.ackAll();
    result.join(1, TimeUnit.SECONDS);

    assertThat(result.isSuccess()).isTrue();
    assertThat(backendFactory.getPayloadCount()).isEqualTo(1);
    assertThat(backendFactory.getLastDescriptorProto().getName())
        .isEqualTo("ProfilesRequestPayload");

    ExportProfilesServiceRequest request =
        ExportProfilesServiceRequest.parseFrom(backendFactory.getLastPayload());
    assertThat(request.getResourceProfilesCount()).isEqualTo(1);
    assertThat(request.hasDictionary()).isTrue();
    assertThat(
            request
                .getResourceProfiles(0)
                .getScopeProfiles(0)
                .getProfiles(0)
                .getOriginalPayloadFormat())
        .isEqualTo("format");

    exporter.close();
  }

  private static OtlpZerobusProfilesExporterBuilder configuredBuilder(
      TestZerobusBackendFactory backendFactory) {
    OtlpZerobusProfilesExporterBuilder builder =
        new OtlpZerobusProfilesExporterBuilder(
            new ZerobusExporterBuilderState(),
            io.opentelemetry.sdk.common.export.MemoryMode.REUSABLE_DATA,
            new ZerobusSharedStreamRegistry(),
            backendFactory);
    return builder
        .setServerEndpoint("https://server.example")
        .setWorkspaceEndpoint("https://workspace.example")
        .setTableName("catalog.schema.profiles")
        .setClientId("client-id")
        .setClientSecret("client-secret");
  }

  private static ProfileData generateFakeProfileData() {
    return ImmutableProfileData.create(
        Resource.create(Attributes.empty()),
        SCOPE_INFO,
        ImmutableProfileDictionaryData.create(
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList(),
            Collections.emptyList()),
        ImmutableValueTypeData.create(1, 2),
        Collections.emptyList(),
        5L,
        6L,
        ImmutableValueTypeData.create(1, 2),
        7L,
        Collections.emptyList(),
        "0123456789abcdef0123456789abcdef",
        Collections.emptyList(),
        3,
        "format",
        ByteBuffer.wrap(new byte[] {4, 5}));
  }
}
