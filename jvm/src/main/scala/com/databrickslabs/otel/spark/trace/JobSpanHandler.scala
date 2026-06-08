package com.databrickslabs.otel.spark.trace

import org.apache.spark.scheduler.{SparkListenerJobStart, SparkListenerJobEnd}

class JobSpanHandler(spanManager: SpanManager) {

  private val SqlExecutionIdKey = "spark.sql.execution.id"

  def onJobStart(event: SparkListenerJobStart): Unit = {
    val sqlExecutionId = Option(event.properties)
      .flatMap(p => Option(p.getProperty(SqlExecutionIdKey)))
      .flatMap(s => scala.util.Try(s.toLong).toOption)

    val stageIds = event.stageInfos.map(_.stageId)

    spanManager.startJobSpan(
      jobId = event.jobId,
      sqlExecutionId = sqlExecutionId,
      stageIds = stageIds,
      jobProperties = event.properties
    )
  }

  def onJobEnd(event: SparkListenerJobEnd): Unit = {
    val (succeeded, result) = event.jobResult match {
      case org.apache.spark.scheduler.JobSucceeded => (true, "succeeded")
      case org.apache.spark.scheduler.JobFailed(ex) => (false, s"failed: ${ex.getMessage}")
    }
    spanManager.endJobSpan(event.jobId, succeeded, result)
  }
}
