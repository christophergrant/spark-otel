package com.databrickslabs.otel.spark.task

import com.databrickslabs.otel.spark.trace.DatabricksRunContext
import io.opentelemetry.api.common.{AttributeKey, Attributes, AttributesBuilder}
import org.apache.spark.scheduler.SparkListenerTaskEnd

/** Pre-allocated AttributeKey instances to avoid per-event allocation. */
private[task] object TaskAttributeKeys {
  // Core task attributes
  val TaskId: AttributeKey[java.lang.Long]        = AttributeKey.longKey("spark.task.id")
  val TaskIndex: AttributeKey[java.lang.Long]      = AttributeKey.longKey("spark.task.index")
  val TaskAttempt: AttributeKey[java.lang.Long]    = AttributeKey.longKey("spark.task.attempt")
  val TaskPartitionId: AttributeKey[java.lang.Long] = AttributeKey.longKey("spark.task.partition.id")
  val StageId: AttributeKey[java.lang.Long]        = AttributeKey.longKey("spark.stage.id")
  val StageAttemptId: AttributeKey[java.lang.Long] = AttributeKey.longKey("spark.stage.attempt.id")
  val ExecutorId: AttributeKey[String]             = AttributeKey.stringKey("spark.executor.id")
  val TaskHost: AttributeKey[String]               = AttributeKey.stringKey("spark.task.host")
  val TaskLocality: AttributeKey[String]           = AttributeKey.stringKey("spark.task.locality")
  val TaskDurationMs: AttributeKey[java.lang.Long] = AttributeKey.longKey("spark.task.duration_ms")
  val TaskFailed: AttributeKey[java.lang.Boolean]  = AttributeKey.booleanKey("spark.task.failed")

  // Scheduling diagnostics
  val TaskSpeculative: AttributeKey[java.lang.Boolean] = AttributeKey.booleanKey("spark.task.speculative")

  // Shuffle metrics
  val ShuffleReadBytes: AttributeKey[java.lang.Long]       = AttributeKey.longKey("spark.task.shuffle.read.bytes")
  val ShuffleWriteBytes: AttributeKey[java.lang.Long]      = AttributeKey.longKey("spark.task.shuffle.write.bytes")
  val ShuffleReadRecords: AttributeKey[java.lang.Long]     = AttributeKey.longKey("spark.task.shuffle.read.records")
  val ShuffleWriteRecords: AttributeKey[java.lang.Long]    = AttributeKey.longKey("spark.task.shuffle.write.records")
  val ShuffleFetchWaitMs: AttributeKey[java.lang.Long]     = AttributeKey.longKey("spark.task.shuffle.fetch_wait_time_ms")
  val ShuffleRemoteBytesRead: AttributeKey[java.lang.Long] = AttributeKey.longKey("spark.task.shuffle.remote.bytes_read")
  val ShuffleLocalBytesRead: AttributeKey[java.lang.Long]  = AttributeKey.longKey("spark.task.shuffle.local.bytes_read")

  // I/O metrics
  val InputBytes: AttributeKey[java.lang.Long]    = AttributeKey.longKey("spark.task.input.bytes")
  val InputRecords: AttributeKey[java.lang.Long]  = AttributeKey.longKey("spark.task.input.records")
  val OutputBytes: AttributeKey[java.lang.Long]   = AttributeKey.longKey("spark.task.output.bytes")
  val OutputRecords: AttributeKey[java.lang.Long] = AttributeKey.longKey("spark.task.output.records")

  // Resource metrics
  val DiskBytesSpilled: AttributeKey[java.lang.Long]    = AttributeKey.longKey("spark.task.disk_bytes_spilled")
  val MemoryBytesSpilled: AttributeKey[java.lang.Long]  = AttributeKey.longKey("spark.task.memory_bytes_spilled")
  val PeakExecutionMemory: AttributeKey[java.lang.Long] = AttributeKey.longKey("spark.task.peak_execution_memory")
  val ExecutorCpuTimeNs: AttributeKey[java.lang.Long]   = AttributeKey.longKey("spark.task.executor_cpu_time_ns")
  val ExecutorRunTimeMs: AttributeKey[java.lang.Long]    = AttributeKey.longKey("spark.task.executor_run_time_ms")
  val JvmGcTimeMs: AttributeKey[java.lang.Long]         = AttributeKey.longKey("spark.task.jvm_gc_time_ms")
  val ResultSize: AttributeKey[java.lang.Long]           = AttributeKey.longKey("spark.task.result_size")

  // Failure attributes
  val FailureReason: AttributeKey[String]      = AttributeKey.stringKey("spark.task.failure_reason")
  val ExceptionType: AttributeKey[String]      = AttributeKey.stringKey("exception.type")
  val ExceptionMessage: AttributeKey[String]   = AttributeKey.stringKey("exception.message")
  val ExceptionStacktrace: AttributeKey[String] = AttributeKey.stringKey("exception.stacktrace")
}

/** Shared attribute extraction for task events. Used by both TaskLogEmitter and TaskSpanEmitter. */
object TaskAttributes {
  private val MaxExceptionStacktraceChars = 8192

  /** Attribute key indicating whether task telemetry came from the driver or executor. */
  val SourceKey = "spark.task.source"
  val SourceDriver = "driver"
  val SourceExecutor = "executor"

  import TaskAttributeKeys._

  def build(
      event: SparkListenerTaskEnd,
      includeSchedulingDiagnostics: Boolean = false,
      runContext: Option[DatabricksRunContext] = None
  ): Attributes =
    builder(event, includeSchedulingDiagnostics, runContext).build()

  def builder(
      event: SparkListenerTaskEnd,
      includeSchedulingDiagnostics: Boolean = false,
      runContext: Option[DatabricksRunContext] = None
  ): AttributesBuilder = {
    val taskInfo = event.taskInfo
    val failed = taskInfo.failed

    val b = Attributes.builder()
      .put(TaskId, taskInfo.taskId: java.lang.Long)
      .put(TaskIndex, taskInfo.index.toLong: java.lang.Long)
      .put(TaskAttempt, taskInfo.attemptNumber.toLong: java.lang.Long)
      .put(TaskPartitionId, taskInfo.partitionId.toLong: java.lang.Long)
      .put(StageId, event.stageId.toLong: java.lang.Long)
      .put(StageAttemptId, event.stageAttemptId.toLong: java.lang.Long)
      .put(ExecutorId, taskInfo.executorId)
      .put(TaskHost, taskInfo.host)
      .put(TaskLocality, taskInfo.taskLocality.toString)
      .put(TaskDurationMs, taskInfo.duration: java.lang.Long)
      .put(TaskFailed, failed: java.lang.Boolean)

    runContext.foreach(_.putAttributes(b))

    if (includeSchedulingDiagnostics) {
      b.put(TaskSpeculative, taskInfo.speculative: java.lang.Boolean)
      schedulingDiagnostics(event.reason).foreach {
        case (key, value: Boolean) => b.put(key, value)
        case (key, value: String)  => b.put(key, value)
      }
    }

    val metrics = event.taskMetrics
    if (metrics != null) {
      b.put(ShuffleReadBytes, metrics.shuffleReadMetrics.totalBytesRead: java.lang.Long)
        .put(ShuffleWriteBytes, metrics.shuffleWriteMetrics.bytesWritten: java.lang.Long)
        .put(ShuffleReadRecords, metrics.shuffleReadMetrics.recordsRead: java.lang.Long)
        .put(ShuffleWriteRecords, metrics.shuffleWriteMetrics.recordsWritten: java.lang.Long)
        .put(ShuffleFetchWaitMs, metrics.shuffleReadMetrics.fetchWaitTime: java.lang.Long)
        .put(ShuffleRemoteBytesRead, metrics.shuffleReadMetrics.remoteBytesRead: java.lang.Long)
        .put(ShuffleLocalBytesRead, metrics.shuffleReadMetrics.localBytesRead: java.lang.Long)
        .put(InputBytes, metrics.inputMetrics.bytesRead: java.lang.Long)
        .put(InputRecords, metrics.inputMetrics.recordsRead: java.lang.Long)
        .put(OutputBytes, metrics.outputMetrics.bytesWritten: java.lang.Long)
        .put(OutputRecords, metrics.outputMetrics.recordsWritten: java.lang.Long)
        .put(DiskBytesSpilled, metrics.diskBytesSpilled: java.lang.Long)
        .put(MemoryBytesSpilled, metrics.memoryBytesSpilled: java.lang.Long)
        .put(PeakExecutionMemory, metrics.peakExecutionMemory: java.lang.Long)
        .put(ExecutorCpuTimeNs, metrics.executorCpuTime: java.lang.Long)
        .put(ExecutorRunTimeMs, metrics.executorRunTime: java.lang.Long)
        .put(JvmGcTimeMs, metrics.jvmGCTime: java.lang.Long)
        .put(ResultSize, metrics.resultSize: java.lang.Long)
    }

    if (failed && event.reason != null) {
      try { b.put(FailureReason, event.reason.toString) } catch { case _: Exception => }
      // OTel semantic convention exception attributes
      event.reason match {
        case ef: org.apache.spark.ExceptionFailure =>
          if (ef.className != null) b.put(ExceptionType, ef.className)
          if (ef.description != null) b.put(ExceptionMessage, ef.description)
          val trace = ef.stackTrace
          if (trace != null && trace.nonEmpty) {
            val sb = new StringBuilder
            sb.append(ef.className).append(": ").append(ef.description).append('\n')
            trace.foreach(frame => sb.append("\tat ").append(frame.toString).append('\n'))
            b.put(ExceptionStacktrace, sb.toString.take(MaxExceptionStacktraceChars))
          }
        case _ =>
      }
    }

    b
  }

  private def schedulingDiagnostics(reason: org.apache.spark.TaskEndReason): Seq[(String, Any)] = {
    val isKilled = reason match {
      case _: org.apache.spark.TaskKilled => true
      case _                             => false
    }

    val reasonText = Option(reason).map(_.toString).getOrElse("")
    val preempted = isPreemptionLike(reasonText)

    Seq(
      if (isKilled) Some("spark.task.killed" -> true) else None,
      if (preempted) Some("spark.task.preempted" -> true) else None,
      if (preempted) Some("spark.task.preemption_reason" -> reasonText.take(512)) else None,
    ).flatten
  }

  private def isPreemptionLike(reasonText: String): Boolean = {
    val normalized = Option(reasonText).getOrElse("").toLowerCase
    normalized.contains("preempt") || normalized.contains("decommission")
  }
}
