/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus;

import static io.opentelemetry.api.common.AttributeKey.stringKey;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.exporter.otlp.internal.data.ImmutableProfileData;
import io.opentelemetry.exporter.otlp.internal.data.ImmutableProfileDictionaryData;
import io.opentelemetry.exporter.otlp.internal.data.ImmutableValueTypeData;
import io.opentelemetry.exporter.otlp.profiles.ProfileData;
import io.opentelemetry.exporter.otlp.zerobus.logs.OtlpZerobusLogRecordExporter;
import io.opentelemetry.exporter.otlp.zerobus.metrics.OtlpZerobusMetricExporter;
import io.opentelemetry.exporter.otlp.zerobus.profiles.OtlpZerobusProfileExporter;
import io.opentelemetry.exporter.otlp.zerobus.trace.OtlpZerobusSpanExporter;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.InstrumentationScopeInfo;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableLongPointData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableMetricData;
import io.opentelemetry.sdk.metrics.internal.data.ImmutableSumData;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.testing.logs.TestLogRecordData;
import io.opentelemetry.sdk.testing.trace.TestSpanData;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.data.StatusData;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "OTEL_ZEROBUS_LIVE", matches = "true")
class ZerobusLiveDatabricksSmokeTest {

  private static final Duration EXPORT_TIMEOUT = Duration.ofSeconds(30);
  private static final InstrumentationScopeInfo SCOPE_INFO =
      InstrumentationScopeInfo.builder("zerobus-live-test").setVersion("1.0").build();
  private static final Resource RESOURCE =
      Resource.create(
          Attributes.builder()
              .put("service.name", "zerobus-live-test")
              .put("test.marker", marker())
              .build());

  @Test
  void exportsTraceRowToDatabricks() {
    String spanName = "zerobus-live-span-" + marker();
    long startNanos = TimeUnit.MILLISECONDS.toNanos(System.currentTimeMillis());

    SpanData span =
        TestSpanData.builder()
            .setHasEnded(true)
            .setSpanContext(
                SpanContext.create(
                    "0123456789abcdef0123456789abcdef",
                    "89abcdef01234567",
                    TraceFlags.getSampled(),
                    TraceState.getDefault()))
            .setName(spanName)
            .setKind(SpanKind.SERVER)
            .setStartEpochNanos(startNanos)
            .setEndEpochNanos(startNanos + TimeUnit.MILLISECONDS.toNanos(250))
            .setStatus(StatusData.ok())
            .setResource(RESOURCE)
            .setInstrumentationScopeInfo(SCOPE_INFO)
            .build();

    try (OtlpZerobusSpanExporter exporter = spanExporter()) {
      assertSuccessful(exporter.export(singletonList(span)));
    }
  }

  @Test
  void exportsLogRowToDatabricks() {
    String body = "zerobus-live-log-" + marker();
    Instant now = Instant.now();

    LogRecordData logRecord =
        TestLogRecordData.builder()
            .setResource(RESOURCE)
            .setInstrumentationScopeInfo(SCOPE_INFO)
            .setBody(body)
            .setAttributes(Attributes.of(stringKey("test.marker"), marker()))
            .setSeverity(Severity.INFO)
            .setSeverityText(Severity.INFO.name())
            .setTimestamp(now)
            .setObservedTimestamp(now.plusMillis(1))
            .build();

    try (OtlpZerobusLogRecordExporter exporter = logExporter()) {
      assertSuccessful(exporter.export(singletonList(logRecord)));
    }
  }

  @Test
  void exportsMetricRowToDatabricks() {
    long startNanos = TimeUnit.MILLISECONDS.toNanos(System.currentTimeMillis());
    String metricName = "zerobus_live_metric_" + marker().replace('-', '_');

    MetricData metric =
        ImmutableMetricData.createLongSum(
            RESOURCE,
            SCOPE_INFO,
            metricName,
            "live smoke test metric",
            "1",
            ImmutableSumData.create(
                true,
                AggregationTemporality.CUMULATIVE,
                singletonList(
                    ImmutableLongPointData.create(
                        startNanos,
                        startNanos + TimeUnit.MILLISECONDS.toNanos(100),
                        Attributes.of(stringKey("test.marker"), marker()),
                        1L))));

    try (OtlpZerobusMetricExporter exporter = metricExporter()) {
      assertSuccessful(exporter.export(singletonList(metric)));
    }
  }

  @Test
  void exportsProfilesRequestToDatabricks() {
    assumeTrue(hasEnv("OTEL_ZEROBUS_PROFILES_TABLE"), "profiles table not configured");

    try (OtlpZerobusProfileExporter exporter = profileExporter()) {
      assertSuccessful(exporter.export(singletonList(profile())));
    }
  }

  private static OtlpZerobusSpanExporter spanExporter() {
    return OtlpZerobusSpanExporter.builder()
        .setServerEndpoint(env("OTEL_ZEROBUS_SERVER_ENDPOINT"))
        .setWorkspaceEndpoint(env("OTEL_ZEROBUS_WORKSPACE_ENDPOINT"))
        .setTableName(env("OTEL_ZEROBUS_TRACES_TABLE"))
        .setClientId(env("OTEL_ZEROBUS_CLIENT_ID"))
        .setClientSecret(env("OTEL_ZEROBUS_CLIENT_SECRET"))
        .setTimeout(EXPORT_TIMEOUT)
        .build();
  }

  private static OtlpZerobusLogRecordExporter logExporter() {
    return OtlpZerobusLogRecordExporter.builder()
        .setServerEndpoint(env("OTEL_ZEROBUS_SERVER_ENDPOINT"))
        .setWorkspaceEndpoint(env("OTEL_ZEROBUS_WORKSPACE_ENDPOINT"))
        .setTableName(env("OTEL_ZEROBUS_LOGS_TABLE"))
        .setClientId(env("OTEL_ZEROBUS_CLIENT_ID"))
        .setClientSecret(env("OTEL_ZEROBUS_CLIENT_SECRET"))
        .setTimeout(EXPORT_TIMEOUT)
        .build();
  }

  private static OtlpZerobusMetricExporter metricExporter() {
    return OtlpZerobusMetricExporter.builder()
        .setServerEndpoint(env("OTEL_ZEROBUS_SERVER_ENDPOINT"))
        .setWorkspaceEndpoint(env("OTEL_ZEROBUS_WORKSPACE_ENDPOINT"))
        .setTableName(env("OTEL_ZEROBUS_METRICS_TABLE"))
        .setClientId(env("OTEL_ZEROBUS_CLIENT_ID"))
        .setClientSecret(env("OTEL_ZEROBUS_CLIENT_SECRET"))
        .setTimeout(EXPORT_TIMEOUT)
        .build();
  }

  private static OtlpZerobusProfileExporter profileExporter() {
    return OtlpZerobusProfileExporter.builder()
        .setServerEndpoint(env("OTEL_ZEROBUS_SERVER_ENDPOINT"))
        .setWorkspaceEndpoint(env("OTEL_ZEROBUS_WORKSPACE_ENDPOINT"))
        .setTableName(env("OTEL_ZEROBUS_PROFILES_TABLE"))
        .setClientId(env("OTEL_ZEROBUS_CLIENT_ID"))
        .setClientSecret(env("OTEL_ZEROBUS_CLIENT_SECRET"))
        .setTimeout(EXPORT_TIMEOUT)
        .build();
  }

  private static void assertSuccessful(CompletableResultCode result) {
    result.join(60, TimeUnit.SECONDS);
    assertThat(result.isSuccess())
        .withFailMessage(
            "Live export failed: %s",
            result.getFailureThrowable() == null
                ? "unknown failure"
                : result.getFailureThrowable().getMessage())
        .isTrue();
  }

  private static String marker() {
    return env("OTEL_ZEROBUS_MARKER");
  }

  private static boolean hasEnv(String name) {
    String value = System.getenv(name);
    return value != null && !value.isEmpty();
  }

  private static ProfileData profile() {
    return ImmutableProfileData.create(
        RESOURCE,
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
        0,
        "live-test-format",
        ByteBuffer.wrap(new byte[] {1, 2, 3}));
  }

  private static String env(String name) {
    String value = System.getenv(name);
    if (value == null || value.isEmpty()) {
      throw new IllegalStateException(name + " must be set");
    }
    return value;
  }
}
