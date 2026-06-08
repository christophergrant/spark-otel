package com.databrickslabs.otel.spark.trace

import io.opentelemetry.api.common.AttributesBuilder
import io.opentelemetry.api.trace.SpanBuilder

import java.util.Properties

final case class DatabricksRunContext(
    jobRunId: Option[String] = None,
    taskRunId: Option[String] = None
) {
  def nonEmpty: Boolean = jobRunId.isDefined || taskRunId.isDefined

  def merge(other: DatabricksRunContext): DatabricksRunContext =
    DatabricksRunContext(
      jobRunId = jobRunId.orElse(other.jobRunId),
      taskRunId = taskRunId.orElse(other.taskRunId)
    )

  def setSpanAttributes(builder: SpanBuilder): Unit = {
    jobRunId.foreach(builder.setAttribute(DatabricksRunContext.JobRunIdKey, _))
    taskRunId.foreach(builder.setAttribute(DatabricksRunContext.TaskRunIdKey, _))
  }

  def putAttributes(builder: AttributesBuilder): Unit = {
    jobRunId.foreach(builder.put(DatabricksRunContext.JobRunIdKey, _))
    taskRunId.foreach(builder.put(DatabricksRunContext.TaskRunIdKey, _))
  }
}

object DatabricksRunContext {
  val JobRunIdKey = "databricks.job.run.id"
  val TaskRunIdKey = "databricks.job.run.task.id"
  val JobTagsKey = "spark.job.tags"

  def fromStrings(jobRunId: String, taskRunId: String): Option[DatabricksRunContext] = {
    val normalized = DatabricksRunContext(
      jobRunId = normalize(jobRunId),
      taskRunId = normalize(taskRunId)
    )
    Option.when(normalized.nonEmpty)(normalized)
  }

  def extractFromTags(jobTags: Iterable[String]): Option[DatabricksRunContext] =
    fromStrings(
      extractTagValue(jobTags, JobRunIdKey).orNull,
      extractTagValue(jobTags, TaskRunIdKey).orNull
    )

  def extractFromProperties(properties: Properties): Option[DatabricksRunContext] = {
    if (properties == null) return None
    val direct = fromStrings(
      properties.getProperty(JobRunIdKey),
      properties.getProperty(TaskRunIdKey)
    )
    direct.orElse {
      Option(properties.getProperty(JobTagsKey))
        .filter(_.nonEmpty)
        .map(_.split(",").iterator.map(_.trim).filter(_.nonEmpty).toSet)
        .flatMap(extractFromTags)
    }
  }

  private def extractTagValue(jobTags: Iterable[String], key: String): Option[String] = {
    if (jobTags == null) return None
    val prefix = s"$key:"
    jobTags.collectFirst {
      case tag if tag != null && tag.contains(prefix) =>
        tag.substring(tag.indexOf(prefix) + prefix.length)
    }.flatMap(normalize)
  }

  private def normalize(value: String): Option[String] =
    Option(value).map(_.trim).filter(_.nonEmpty)
}
