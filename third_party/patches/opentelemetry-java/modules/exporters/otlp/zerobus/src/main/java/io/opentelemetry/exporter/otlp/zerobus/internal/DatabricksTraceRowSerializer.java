/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import io.opentelemetry.exporter.otlp.zerobus.internal.proto.TraceSpanRow;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.util.Collection;
import java.util.function.Consumer;

public final class DatabricksTraceRowSerializer {

  private DatabricksTraceRowSerializer() {}

  public static void write(Collection<SpanData> spans, Consumer<byte[]> consumer) {
    for (SpanData span : spans) {
      consumer.accept(toRow(span).toByteArray());
    }
  }

  private static TraceSpanRow toRow(SpanData span) {
    TraceSpanRow.Builder builder =
        TraceSpanRow.newBuilder()
            .setTraceId(span.getTraceId())
            .setSpanId(span.getSpanId())
            .setTraceState(DatabricksRowEncoding.traceStateOrEmpty(span.getSpanContext()))
            .setParentSpanId(DatabricksRowEncoding.spanIdOrEmpty(span.getParentSpanContext()))
            .setFlags(DatabricksRowEncoding.flags(span.getSpanContext()))
            .setName(span.getName())
            .setKind(span.getKind().name())
            .setStartTimeUnixNano(span.getStartEpochNanos())
            .setEndTimeUnixNano(span.getEndEpochNanos())
            .putAllAttributes(DatabricksRowEncoding.encodeAttributes(span.getAttributes()))
            .setDroppedAttributesCount(
                DatabricksRowEncoding.droppedCount(
                    span.getTotalAttributeCount(), span.getAttributes().size()))
            .setDroppedEventsCount(
                DatabricksRowEncoding.droppedCount(
                    span.getTotalRecordedEvents(), span.getEvents().size()))
            .setDroppedLinksCount(
                DatabricksRowEncoding.droppedCount(
                    span.getTotalRecordedLinks(), span.getLinks().size()))
            .setStatus(
                TraceSpanRow.TraceStatusRow.newBuilder()
                    .setMessage(
                        DatabricksRowEncoding.emptyIfNull(span.getStatus().getDescription()))
                    .setCode(span.getStatus().getStatusCode().name())
                    .build())
            .setResource(DatabricksRowEncoding.toTraceResourceRow(span.getResource()))
            .setResourceSchemaUrl(
                DatabricksRowEncoding.emptyIfNull(span.getResource().getSchemaUrl()))
            .setInstrumentationScope(
                DatabricksRowEncoding.toTraceInstrumentationScopeRow(
                    span.getInstrumentationScopeInfo()))
            .setSpanSchemaUrl(
                DatabricksRowEncoding.emptyIfNull(
                    span.getInstrumentationScopeInfo().getSchemaUrl()));

    for (EventData event : span.getEvents()) {
      builder.addEvents(toEventRow(event));
    }
    for (LinkData link : span.getLinks()) {
      builder.addLinks(toLinkRow(link));
    }
    return builder.build();
  }

  private static TraceSpanRow.TraceEventRow toEventRow(EventData event) {
    return TraceSpanRow.TraceEventRow.newBuilder()
        .setTimeUnixNano(event.getEpochNanos())
        .setName(event.getName())
        .putAllAttributes(DatabricksRowEncoding.encodeAttributes(event.getAttributes()))
        .setDroppedAttributesCount(
            DatabricksRowEncoding.droppedCount(
                event.getTotalAttributeCount(), event.getAttributes().size()))
        .build();
  }

  private static TraceSpanRow.TraceLinkRow toLinkRow(LinkData link) {
    return TraceSpanRow.TraceLinkRow.newBuilder()
        .setTraceId(DatabricksRowEncoding.traceIdOrEmpty(link.getSpanContext()))
        .setSpanId(DatabricksRowEncoding.spanIdOrEmpty(link.getSpanContext()))
        .setTraceState(DatabricksRowEncoding.traceStateOrEmpty(link.getSpanContext()))
        .putAllAttributes(DatabricksRowEncoding.encodeAttributes(link.getAttributes()))
        .setDroppedAttributesCount(
            DatabricksRowEncoding.droppedCount(
                link.getTotalAttributeCount(), link.getAttributes().size()))
        .setFlags(DatabricksRowEncoding.flags(link.getSpanContext()))
        .build();
  }
}
