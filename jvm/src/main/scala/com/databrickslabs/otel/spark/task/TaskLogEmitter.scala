package com.databrickslabs.otel.spark.task

import com.databrickslabs.otel.spark.trace.SpanManager
import io.opentelemetry.api.logs.{Logger, Severity}
import org.apache.spark.scheduler.SparkListenerTaskEnd

import java.time.Instant

class TaskLogEmitter(
    logger: Logger,
    spanManager: SpanManager,
    includeSchedulingDiagnostics: Boolean = false
) {

  def emit(event: SparkListenerTaskEnd): Unit = {
    val taskInfo = event.taskInfo
    val failed = taskInfo.failed
    val runContext = spanManager.getStageRunContext(event.stageId, event.stageAttemptId)

    val attrsWithSource = TaskAttributes.build(event, includeSchedulingDiagnostics, runContext)

    val logBuilder = logger
      .logRecordBuilder()
      .setSeverity(if (failed) Severity.ERROR else Severity.INFO)
      .setSeverityText(if (failed) "ERROR" else "INFO")
      .setBody(s"Task ${taskInfo.taskId} ${if (failed) "failed" else "completed"} on stage ${event.stageId}.${event.stageAttemptId}")
      .setTimestamp(Instant.ofEpochMilli(taskInfo.finishTime))
      .setAllAttributes(attrsWithSource)

    // Correlate to parent stage span
    spanManager.getStageContext(event.stageId, event.stageAttemptId).foreach { ctx =>
      logBuilder.setContext(ctx)
    }

    logBuilder.emit()
  }
}
