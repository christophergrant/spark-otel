package com.databrickslabs.otel.spark.task

import com.databrickslabs.otel.spark.trace.SpanManager
import io.opentelemetry.api.trace.{Span, StatusCode, Tracer}
import io.opentelemetry.context.Context
import org.apache.spark.{
  ExceptionFailure,
  ExecutorLostFailure,
  FetchFailed,
  Resubmitted,
  Success,
  TaskCommitDenied,
  TaskEndReason,
  TaskKilled,
  UnknownReason
}
import org.apache.spark.scheduler.SparkListenerTaskEnd

import java.time.Instant

class TaskSpanEmitter(
    tracer: Tracer,
    spanManager: SpanManager,
    includeSchedulingDiagnostics: Boolean = false
) {

  def emit(event: SparkListenerTaskEnd): Unit = {
    val taskInfo = event.taskInfo
    val runContext = spanManager.getStageRunContext(event.stageId, event.stageAttemptId)
    val attrs = TaskAttributes.build(event, includeSchedulingDiagnostics, runContext)

    val parentCtx = spanManager
      .getStageContext(event.stageId, event.stageAttemptId)
      .getOrElse(Context.current())

    val span = tracer
      .spanBuilder(s"spark.task ${taskInfo.taskId}")
      .setParent(parentCtx)
      .setStartTimestamp(Instant.ofEpochMilli(taskInfo.launchTime))
      .setAllAttributes(attrs)
      .startSpan()

    applyStatus(span, event.reason)
    span.end(Instant.ofEpochMilli(taskInfo.finishTime))
  }

  private def applyStatus(span: Span, reason: TaskEndReason): Unit =
    TaskSpanEmitter.classify(reason) match {
      case TaskSpanEmitter.Ok =>
        span.setStatus(StatusCode.OK)
      case TaskSpanEmitter.Error(kind, description) =>
        span.setAttribute(TaskSpanEmitter.FailureKindKey, kind)
        span.setStatus(StatusCode.ERROR, description)
    }
}

object TaskSpanEmitter {
  val FailureKindKey = "spark.task.failure.kind"

  sealed trait Outcome
  case object Ok extends Outcome
  final case class Error(kind: String, description: String) extends Outcome

  // Classify by TaskEndReason so KILLED/Resubmitted/ExecutorLost land as ERROR,
  // not Unset. `TaskInfo.failed` only covers the FAILED state and misses these.
  def classify(reason: TaskEndReason): Outcome = reason match {
    case null | Success                      => Ok
    case ef: ExceptionFailure                => Error("exception", describe(ef))
    case ff: FetchFailed                     => Error("fetch_failed", ff.toString)
    case tk: TaskKilled                      => Error("killed", tk.toString)
    case Resubmitted                         => Error("resubmitted", "Resubmitted")
    case el: ExecutorLostFailure             => Error("executor_lost", el.toString)
    case cd: TaskCommitDenied                => Error("commit_denied", cd.toString)
    case UnknownReason                       => Error("unknown", "UnknownReason")
    case other                               => Error("other", Option(other).map(_.toString).getOrElse("Task failed"))
  }

  private def describe(ef: ExceptionFailure): String = {
    val cls = Option(ef.className).getOrElse("Exception")
    val msg = Option(ef.description).getOrElse("")
    if (msg.isEmpty) cls else s"$cls: $msg"
  }
}
