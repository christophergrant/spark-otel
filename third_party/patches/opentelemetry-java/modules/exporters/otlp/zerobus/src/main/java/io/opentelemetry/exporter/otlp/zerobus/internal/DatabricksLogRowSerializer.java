/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import io.opentelemetry.exporter.otlp.zerobus.internal.proto.LogRecordRow;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import java.util.Collection;
import java.util.function.Consumer;

public final class DatabricksLogRowSerializer {

  private DatabricksLogRowSerializer() {}

  public static void write(Collection<LogRecordData> logs, Consumer<byte[]> consumer) {
    for (LogRecordData log : logs) {
      consumer.accept(toRow(log).toByteArray());
    }
  }

  private static LogRecordRow toRow(LogRecordData log) {
    return LogRecordRow.newBuilder()
        .setEventName(DatabricksRowEncoding.emptyIfNull(log.getEventName()))
        .setTraceId(DatabricksRowEncoding.traceIdOrEmpty(log.getSpanContext()))
        .setSpanId(DatabricksRowEncoding.spanIdOrEmpty(log.getSpanContext()))
        .setTimeUnixNano(log.getTimestampEpochNanos())
        .setObservedTimeUnixNano(log.getObservedTimestampEpochNanos())
        .setSeverityNumber(Integer.toString(log.getSeverity().getSeverityNumber()))
        .setSeverityText(
            DatabricksRowEncoding.emptyIfNull(
                log.getSeverityText() != null ? log.getSeverityText() : log.getSeverity().name()))
        .setBody(DatabricksRowEncoding.bodyToString(log.getBodyValue()))
        .putAllAttributes(DatabricksRowEncoding.encodeAttributes(log.getAttributes()))
        .setDroppedAttributesCount(
            DatabricksRowEncoding.droppedCount(
                log.getTotalAttributeCount(), log.getAttributes().size()))
        .setFlags(0)
        .setResource(DatabricksRowEncoding.toLogResourceRow(log.getResource()))
        .setResourceSchemaUrl(DatabricksRowEncoding.emptyIfNull(log.getResource().getSchemaUrl()))
        .setInstrumentationScope(
            DatabricksRowEncoding.toLogInstrumentationScopeRow(
                log.getInstrumentationScopeInfo()))
        .setLogSchemaUrl(
            DatabricksRowEncoding.emptyIfNull(log.getInstrumentationScopeInfo().getSchemaUrl()))
        .build();
  }
}
