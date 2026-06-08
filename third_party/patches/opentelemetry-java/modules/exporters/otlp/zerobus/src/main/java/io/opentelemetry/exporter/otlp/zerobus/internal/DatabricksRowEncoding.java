/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.Value;
import io.opentelemetry.api.common.ValueType;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.exporter.otlp.zerobus.internal.proto.LogRecordRow;
import io.opentelemetry.exporter.otlp.zerobus.internal.proto.MetricPointRow;
import io.opentelemetry.exporter.otlp.zerobus.internal.proto.TraceSpanRow;
import io.opentelemetry.sdk.common.InstrumentationScopeInfo;
import io.opentelemetry.sdk.resources.Resource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

final class DatabricksRowEncoding {

  private DatabricksRowEncoding() {}

  static Map<String, String> encodeAttributes(Attributes attributes) {
    Map<String, String> encoded = new HashMap<>();
    attributes.forEach((key, value) -> encoded.put(key.getKey(), encodeAttributeValue(value)));
    return encoded;
  }

  static TraceSpanRow.ResourceRow toTraceResourceRow(Resource resource) {
    return TraceSpanRow.ResourceRow.newBuilder()
        .putAllAttributes(encodeAttributes(resource.getAttributes()))
        .setDroppedAttributesCount(0)
        .build();
  }

  static TraceSpanRow.InstrumentationScopeRow toTraceInstrumentationScopeRow(
      InstrumentationScopeInfo scopeInfo) {
    return TraceSpanRow.InstrumentationScopeRow.newBuilder()
        .setName(emptyIfNull(scopeInfo.getName()))
        .setVersion(emptyIfNull(scopeInfo.getVersion()))
        .putAllAttributes(encodeAttributes(scopeInfo.getAttributes()))
        .setDroppedAttributesCount(0)
        .build();
  }

  static LogRecordRow.ResourceRow toLogResourceRow(Resource resource) {
    return LogRecordRow.ResourceRow.newBuilder()
        .putAllAttributes(encodeAttributes(resource.getAttributes()))
        .setDroppedAttributesCount(0)
        .build();
  }

  static LogRecordRow.InstrumentationScopeRow toLogInstrumentationScopeRow(
      InstrumentationScopeInfo scopeInfo) {
    return LogRecordRow.InstrumentationScopeRow.newBuilder()
        .setName(emptyIfNull(scopeInfo.getName()))
        .setVersion(emptyIfNull(scopeInfo.getVersion()))
        .putAllAttributes(encodeAttributes(scopeInfo.getAttributes()))
        .setDroppedAttributesCount(0)
        .build();
  }

  static MetricPointRow.ResourceRow toMetricResourceRow(Resource resource) {
    return MetricPointRow.ResourceRow.newBuilder()
        .putAllAttributes(encodeAttributes(resource.getAttributes()))
        .setDroppedAttributesCount(0)
        .build();
  }

  static MetricPointRow.InstrumentationScopeRow toMetricInstrumentationScopeRow(
      InstrumentationScopeInfo scopeInfo) {
    return MetricPointRow.InstrumentationScopeRow.newBuilder()
        .setName(emptyIfNull(scopeInfo.getName()))
        .setVersion(emptyIfNull(scopeInfo.getVersion()))
        .putAllAttributes(encodeAttributes(scopeInfo.getAttributes()))
        .setDroppedAttributesCount(0)
        .build();
  }

  static int droppedCount(int totalCount, int presentCount) {
    return Math.max(totalCount - presentCount, 0);
  }

  static String traceIdOrEmpty(SpanContext spanContext) {
    return spanContext.isValid() ? spanContext.getTraceId() : "";
  }

  static String spanIdOrEmpty(SpanContext spanContext) {
    return spanContext.isValid() ? spanContext.getSpanId() : "";
  }

  static String traceStateOrEmpty(SpanContext spanContext) {
    return spanContext.isValid() ? spanContext.getTraceState().toString() : "";
  }

  static int flags(SpanContext spanContext) {
    return spanContext.isValid() ? Byte.toUnsignedInt(spanContext.getTraceFlags().asByte()) : 0;
  }

  static String bodyToString(@Nullable Value<?> value) {
    if (value == null || value.getType() == ValueType.EMPTY) {
      return "";
    }
    return value.asString();
  }

  static String emptyIfNull(@Nullable String value) {
    return value == null ? "" : value;
  }

  private static String encodeAttributeValue(Object value) {
    if (value instanceof Value) {
      return bodyToString((Value<?>) value);
    }
    if (value instanceof List) {
      StringBuilder encoded = new StringBuilder();
      encoded.append('[');
      boolean first = true;
      for (Object item : (List<?>) value) {
        if (!first) {
          encoded.append(',');
        }
        encoded.append(encodeAttributeValue(item));
        first = false;
      }
      encoded.append(']');
      return encoded.toString();
    }
    return String.valueOf(value);
  }
}
