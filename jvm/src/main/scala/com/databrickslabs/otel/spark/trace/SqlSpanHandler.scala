package com.databrickslabs.otel.spark.trace

import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionStart, SparkListenerSQLExecutionEnd}

class SqlSpanHandler(spanManager: SpanManager) {

  def onSqlStart(event: SparkListenerSQLExecutionStart): Unit = {
    spanManager.startSqlSpan(
      executionId = event.executionId,
      description = event.description,
      physicalPlan = event.physicalPlanDescription,
      jobGroupId = event.jobGroupId,
      jobTags = event.jobTags
    )
  }

  def onSqlEnd(event: SparkListenerSQLExecutionEnd): Unit = {
    spanManager.endSqlSpan(
      executionId = event.executionId,
      errorMessage = event.errorMessage
    )
  }
}
