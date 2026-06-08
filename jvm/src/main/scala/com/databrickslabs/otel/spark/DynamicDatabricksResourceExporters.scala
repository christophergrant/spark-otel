package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.trace.DatabricksRunContext
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.logs.`export`.LogRecordExporter
import io.opentelemetry.sdk.logs.data.LogRecordData
import io.opentelemetry.sdk.metrics.`export`.MetricExporter
import io.opentelemetry.sdk.metrics.data.{DelegatingMetricData, MetricData, PointData}
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.trace.`export`.SpanExporter
import io.opentelemetry.sdk.trace.data.{DelegatingSpanData, SpanData}

import java.util
import scala.jdk.CollectionConverters._

object DynamicDatabricksResourceExporters {
  def wrap(delegate: SpanExporter): SpanExporter = new ResourceAugmentingSpanExporter(delegate)
  def wrap(delegate: LogRecordExporter): LogRecordExporter = new ResourceAugmentingLogExporter(delegate)
  def wrap(delegate: MetricExporter): MetricExporter = new ResourceAugmentingMetricExporter(delegate)

  private val JobRunIdAttrKey = AttributeKey.stringKey(DatabricksRunContext.JobRunIdKey)
  private val TaskRunIdAttrKey = AttributeKey.stringKey(DatabricksRunContext.TaskRunIdKey)

  private def mergeResource(resource: Resource, runContext: DatabricksRunContext): Resource = {
    if (!runContext.nonEmpty) return resource
    val overrideAttrs = io.opentelemetry.api.common.Attributes.builder()
    runContext.jobRunId.foreach(overrideAttrs.put(JobRunIdAttrKey, _))
    runContext.taskRunId.foreach(overrideAttrs.put(TaskRunIdAttrKey, _))
    resource.merge(Resource.create(overrideAttrs.build()))
  }

  private def spanRunContext(span: SpanData): Option[DatabricksRunContext] =
    DatabricksRunContext.fromStrings(
      span.getAttributes.get(JobRunIdAttrKey),
      span.getAttributes.get(TaskRunIdAttrKey)
    )

  private def logRunContext(log: LogRecordData): Option[DatabricksRunContext] =
    DatabricksRunContext.fromStrings(
      log.getAttributes.get(JobRunIdAttrKey),
      log.getAttributes.get(TaskRunIdAttrKey)
    )

  private def metricRunContext(metric: MetricData): Option[DatabricksRunContext] = {
    val points = metric.getData.getPoints.asScala.iterator
    points.flatMap {
      case point: PointData =>
        DatabricksRunContext.fromStrings(
          point.getAttributes.get(JobRunIdAttrKey),
          point.getAttributes.get(TaskRunIdAttrKey)
        ).iterator
      case _ =>
        Iterator.empty
    }.toSeq.headOption
  }

  private final class ResourceAugmentingSpanExporter(delegate: SpanExporter) extends SpanExporter {
    override def `export`(spans: util.Collection[SpanData]): CompletableResultCode =
      delegate.`export`(spans.asScala.map { span =>
        spanRunContext(span) match {
          case Some(runContext) => new ResourceAugmentedSpanData(span, mergeResource(span.getResource, runContext))
          case None => span
        }
      }.asJavaCollection)

    override def flush(): CompletableResultCode = delegate.flush()
    override def shutdown(): CompletableResultCode = delegate.shutdown()
  }

  private final class ResourceAugmentingLogExporter(delegate: LogRecordExporter) extends LogRecordExporter {
    override def `export`(logs: util.Collection[LogRecordData]): CompletableResultCode =
      delegate.`export`(logs.asScala.map { log =>
        logRunContext(log) match {
          case Some(runContext) => new ResourceAugmentedLogRecordData(log, mergeResource(log.getResource, runContext))
          case None => log
        }
      }.asJavaCollection)

    override def flush(): CompletableResultCode = delegate.flush()
    override def shutdown(): CompletableResultCode = delegate.shutdown()
  }

  private final class ResourceAugmentingMetricExporter(delegate: MetricExporter) extends MetricExporter {
    override def `export`(metrics: util.Collection[MetricData]): CompletableResultCode =
      delegate.`export`(metrics.asScala.map { metric =>
        metricRunContext(metric) match {
          case Some(runContext) => new ResourceAugmentedMetricData(metric, mergeResource(metric.getResource, runContext))
          case None => metric
        }
      }.asJavaCollection)

    override def getAggregationTemporality(
        instrumentType: io.opentelemetry.sdk.metrics.InstrumentType
    ): io.opentelemetry.sdk.metrics.data.AggregationTemporality =
      delegate.getAggregationTemporality(instrumentType)

    override def getDefaultAggregation(
        instrumentType: io.opentelemetry.sdk.metrics.InstrumentType
    ): io.opentelemetry.sdk.metrics.Aggregation =
      delegate.getDefaultAggregation(instrumentType)

    override def flush(): CompletableResultCode = delegate.flush()
    override def shutdown(): CompletableResultCode = delegate.shutdown()
  }

  private final class ResourceAugmentedSpanData(delegate: SpanData, resource: Resource)
      extends DelegatingSpanData(delegate) {
    override def getResource: Resource = resource
  }

  private final class ResourceAugmentedMetricData(delegate: MetricData, resource: Resource)
      extends DelegatingMetricData(delegate) {
    override def getResource: Resource = resource
  }

  private final class ResourceAugmentedLogRecordData(delegate: LogRecordData, resource: Resource) extends LogRecordData {
    override def getResource: Resource = resource
    override def getInstrumentationScopeInfo = delegate.getInstrumentationScopeInfo
    override def getTimestampEpochNanos: Long = delegate.getTimestampEpochNanos
    override def getObservedTimestampEpochNanos: Long = delegate.getObservedTimestampEpochNanos
    override def getSpanContext = delegate.getSpanContext
    override def getSeverity = delegate.getSeverity
    override def getSeverityText: String = delegate.getSeverityText
    override def getBody = delegate.getBody
    override def getBodyValue = delegate.getBodyValue
    override def getAttributes = delegate.getAttributes
    override def getTotalAttributeCount: Int = delegate.getTotalAttributeCount
    override def getEventName: String = delegate.getEventName
  }
}
