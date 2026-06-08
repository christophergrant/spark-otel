/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.exporter.otlp.zerobus.internal.proto.MetricPointRow;
import io.opentelemetry.sdk.metrics.data.DoubleExemplarData;
import io.opentelemetry.sdk.metrics.data.DoublePointData;
import io.opentelemetry.sdk.metrics.data.ExemplarData;
import io.opentelemetry.sdk.metrics.data.ExponentialHistogramBuckets;
import io.opentelemetry.sdk.metrics.data.ExponentialHistogramPointData;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.metrics.data.LongExemplarData;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.data.MetricDataType;
import io.opentelemetry.sdk.metrics.data.PointData;
import io.opentelemetry.sdk.metrics.data.SummaryPointData;
import io.opentelemetry.sdk.metrics.data.ValueAtQuantile;
import java.util.Collection;
import java.util.function.Consumer;

public final class DatabricksMetricRowSerializer {

  private DatabricksMetricRowSerializer() {}

  public static void write(Collection<MetricData> metrics, Consumer<byte[]> consumer) {
    for (MetricData metric : metrics) {
      MetricDataType type = metric.getType();
      switch (type) {
        case LONG_GAUGE:
          for (LongPointData point : metric.getLongGaugeData().getPoints()) {
            consumer.accept(
                baseBuilder(metric, "gauge").setGauge(toGaugeRow(point)).build().toByteArray());
          }
          break;
        case DOUBLE_GAUGE:
          for (DoublePointData point : metric.getDoubleGaugeData().getPoints()) {
            consumer.accept(
                baseBuilder(metric, "gauge").setGauge(toGaugeRow(point)).build().toByteArray());
          }
          break;
        case LONG_SUM:
          for (LongPointData point : metric.getLongSumData().getPoints()) {
            consumer.accept(
                baseBuilder(metric, "sum")
                    .setSum(
                        toSumRow(
                            point,
                            metric.getLongSumData().getAggregationTemporality().name(),
                            metric.getLongSumData().isMonotonic()))
                    .build()
                    .toByteArray());
          }
          break;
        case DOUBLE_SUM:
          for (DoublePointData point : metric.getDoubleSumData().getPoints()) {
            consumer.accept(
                baseBuilder(metric, "sum")
                    .setSum(
                        toSumRow(
                            point,
                            metric.getDoubleSumData().getAggregationTemporality().name(),
                            metric.getDoubleSumData().isMonotonic()))
                    .build()
                    .toByteArray());
          }
          break;
        case HISTOGRAM:
          for (HistogramPointData point : metric.getHistogramData().getPoints()) {
            consumer.accept(
                baseBuilder(metric, "histogram")
                    .setHistogram(
                        toHistogramRow(
                            point, metric.getHistogramData().getAggregationTemporality().name()))
                    .build()
                    .toByteArray());
          }
          break;
        case EXPONENTIAL_HISTOGRAM:
          for (ExponentialHistogramPointData point :
              metric.getExponentialHistogramData().getPoints()) {
            consumer.accept(
                baseBuilder(metric, "exponential_histogram")
                    .setExponentialHistogram(
                        toExponentialHistogramRow(
                            point,
                            metric.getExponentialHistogramData()
                                .getAggregationTemporality()
                                .name()))
                    .build()
                    .toByteArray());
          }
          break;
        case SUMMARY:
          for (SummaryPointData point : metric.getSummaryData().getPoints()) {
            consumer.accept(
                baseBuilder(metric, "summary")
                    .setSummary(toSummaryRow(point))
                    .build()
                    .toByteArray());
          }
          break;
      }
    }
  }

  private static MetricPointRow.Builder baseBuilder(MetricData metric, String metricType) {
    return MetricPointRow.newBuilder()
        .setName(metric.getName())
        .setDescription(metric.getDescription())
        .setUnit(metric.getUnit())
        .setMetricType(metricType)
        .setResource(DatabricksRowEncoding.toMetricResourceRow(metric.getResource()))
        .setResourceSchemaUrl(
            DatabricksRowEncoding.emptyIfNull(metric.getResource().getSchemaUrl()))
        .setInstrumentationScope(
            DatabricksRowEncoding.toMetricInstrumentationScopeRow(
                metric.getInstrumentationScopeInfo()))
        .setMetricSchemaUrl(
            DatabricksRowEncoding.emptyIfNull(metric.getInstrumentationScopeInfo().getSchemaUrl()));
  }

  private static MetricPointRow.GaugeRow toGaugeRow(DoublePointData point) {
    return gaugeBuilder(point).setValue(point.getValue()).build();
  }

  private static MetricPointRow.GaugeRow toGaugeRow(LongPointData point) {
    return gaugeBuilder(point).setValue(point.getValue()).build();
  }

  private static MetricPointRow.GaugeRow.Builder gaugeBuilder(PointData point) {
    MetricPointRow.GaugeRow.Builder builder =
        MetricPointRow.GaugeRow.newBuilder()
            .setStartTimeUnixNano(point.getStartEpochNanos())
            .setTimeUnixNano(point.getEpochNanos())
            .putAllAttributes(DatabricksRowEncoding.encodeAttributes(point.getAttributes()))
            .setFlags(0);
    for (ExemplarData exemplar : point.getExemplars()) {
      builder.addExemplars(toExemplarRow(exemplar));
    }
    return builder;
  }

  private static MetricPointRow.SumRow toSumRow(
      DoublePointData point, String aggregationTemporality, boolean monotonic) {
    return sumBuilder(point, aggregationTemporality, monotonic).setValue(point.getValue()).build();
  }

  private static MetricPointRow.SumRow toSumRow(
      LongPointData point, String aggregationTemporality, boolean monotonic) {
    return sumBuilder(point, aggregationTemporality, monotonic).setValue(point.getValue()).build();
  }

  private static MetricPointRow.SumRow.Builder sumBuilder(
      PointData point, String aggregationTemporality, boolean monotonic) {
    MetricPointRow.SumRow.Builder builder =
        MetricPointRow.SumRow.newBuilder()
            .setStartTimeUnixNano(point.getStartEpochNanos())
            .setTimeUnixNano(point.getEpochNanos())
            .putAllAttributes(DatabricksRowEncoding.encodeAttributes(point.getAttributes()))
            .setFlags(0)
            .setAggregationTemporality(aggregationTemporality)
            .setIsMonotonic(monotonic);
    for (ExemplarData exemplar : point.getExemplars()) {
      builder.addExemplars(toExemplarRow(exemplar));
    }
    return builder;
  }

  private static MetricPointRow.HistogramRow toHistogramRow(
      HistogramPointData point, String aggregationTemporality) {
    MetricPointRow.HistogramRow.Builder builder =
        MetricPointRow.HistogramRow.newBuilder()
            .setStartTimeUnixNano(point.getStartEpochNanos())
            .setTimeUnixNano(point.getEpochNanos())
            .setCount(point.getCount())
            .setSum(point.getSum())
            .addAllExplicitBounds(point.getBoundaries())
            .addAllBucketCounts(point.getCounts())
            .putAllAttributes(DatabricksRowEncoding.encodeAttributes(point.getAttributes()))
            .setFlags(0)
            .setAggregationTemporality(aggregationTemporality);
    if (point.hasMin()) {
      builder.setMin(point.getMin());
    }
    if (point.hasMax()) {
      builder.setMax(point.getMax());
    }
    for (DoubleExemplarData exemplar : point.getExemplars()) {
      builder.addExemplars(toExemplarRow(exemplar));
    }
    return builder.build();
  }

  private static MetricPointRow.ExponentialHistogramRow toExponentialHistogramRow(
      ExponentialHistogramPointData point, String aggregationTemporality) {
    MetricPointRow.ExponentialHistogramRow.Builder builder =
        MetricPointRow.ExponentialHistogramRow.newBuilder()
            .setStartTimeUnixNano(point.getStartEpochNanos())
            .setTimeUnixNano(point.getEpochNanos())
            .setCount(point.getCount())
            .setSum(point.getSum())
            .setZeroCount(point.getZeroCount())
            .setScale(point.getScale())
            .setPositiveBucket(toBucketsRow(point.getPositiveBuckets()))
            .setNegativeBucket(toBucketsRow(point.getNegativeBuckets()))
            .putAllAttributes(DatabricksRowEncoding.encodeAttributes(point.getAttributes()))
            .setFlags(0)
            .setAggregationTemporality(aggregationTemporality)
            .setZeroThreshold(0);
    if (point.hasMin()) {
      builder.setMin(point.getMin());
    }
    if (point.hasMax()) {
      builder.setMax(point.getMax());
    }
    for (DoubleExemplarData exemplar : point.getExemplars()) {
      builder.addExemplars(toExemplarRow(exemplar));
    }
    return builder.build();
  }

  private static MetricPointRow.ExponentialHistogramBucketsRow toBucketsRow(
      ExponentialHistogramBuckets buckets) {
    return MetricPointRow.ExponentialHistogramBucketsRow.newBuilder()
        .setOffset(buckets.getOffset())
        .addAllBucketCounts(buckets.getBucketCounts())
        .build();
  }

  private static MetricPointRow.SummaryRow toSummaryRow(SummaryPointData point) {
    MetricPointRow.SummaryRow.Builder builder =
        MetricPointRow.SummaryRow.newBuilder()
            .setStartTimeUnixNano(point.getStartEpochNanos())
            .setTimeUnixNano(point.getEpochNanos())
            .setCount(point.getCount())
            .setSum(point.getSum())
            .putAllAttributes(DatabricksRowEncoding.encodeAttributes(point.getAttributes()))
            .setFlags(0);
    for (ValueAtQuantile valueAtQuantile : point.getValues()) {
      builder.addQuantileValues(
          MetricPointRow.SummaryQuantileValueRow.newBuilder()
              .setQuantile(valueAtQuantile.getQuantile())
              .setValue(valueAtQuantile.getValue())
              .build());
    }
    return builder.build();
  }

  private static MetricPointRow.ExemplarRow toExemplarRow(ExemplarData exemplar) {
    MetricPointRow.ExemplarRow.Builder builder =
        MetricPointRow.ExemplarRow.newBuilder()
            .setTimeUnixNano(exemplar.getEpochNanos())
            .putAllFilteredAttributes(
                DatabricksRowEncoding.encodeAttributes(exemplar.getFilteredAttributes()));
    SpanContext spanContext = exemplar.getSpanContext();
    builder
        .setTraceId(DatabricksRowEncoding.traceIdOrEmpty(spanContext))
        .setSpanId(DatabricksRowEncoding.spanIdOrEmpty(spanContext));
    if (exemplar instanceof DoubleExemplarData) {
      builder.setValue(((DoubleExemplarData) exemplar).getValue());
    } else if (exemplar instanceof LongExemplarData) {
      builder.setValue(((LongExemplarData) exemplar).getValue());
    }
    return builder.build();
  }
}
