package com.databrickslabs.otel.spark.metrics

import com.databrickslabs.otel.spark.trace.SpanManager
import io.opentelemetry.api.common.{Attributes, AttributesBuilder}
import org.apache.spark.scheduler.{SparkListenerJobEnd, SparkListenerStageCompleted, SparkListenerTaskEnd}

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

class MetricsRecorder(registry: MetricsRegistry, spanManager: Option[SpanManager] = None) {

  /** Per-stage accumulator for aggregate byte counters. */
  private class StageAccumulator {
    val inputBytes = new AtomicLong(0L)
    val outputBytes = new AtomicLong(0L)
    val shuffleReadBytes = new AtomicLong(0L)
    val shuffleWriteBytes = new AtomicLong(0L)
    val inputRecords = new AtomicLong(0L)
    val outputRecords = new AtomicLong(0L)
    val shuffleReadRecords = new AtomicLong(0L)
    val shuffleWriteRecords = new AtomicLong(0L)
  }

  private val stageAccumulators = new ConcurrentHashMap[(Int, Int), StageAccumulator]()

  private def getAccumulator(stageId: Int, attemptId: Int): StageAccumulator =
    stageAccumulators.computeIfAbsent((stageId, attemptId), _ => new StageAccumulator)

  def recordJobDuration(event: SparkListenerJobEnd, startTimeMs: Long): Unit = {
    val durationMs = event.time - startTimeMs
    val result = event.jobResult match {
      case org.apache.spark.scheduler.JobSucceeded => "succeeded"
      case _ => "failed"
    }
    val attrs = Attributes.builder()
      .put("spark.job.id", event.jobId.toLong)
      .put("spark.job.result", result)
    spanManager.flatMap(_.getJobRunContext(event.jobId)).foreach(_.putAttributes(attrs))
    val builtAttrs = attrs.build()
    registry.jobDuration.record(durationMs.toDouble, builtAttrs)
    registry.jobCount.add(1L, builtAttrs)
  }

  def recordStageMetrics(event: SparkListenerStageCompleted): Unit = {
    val info = event.stageInfo
    val status = info.failureReason match {
      case Some(_) => "failed"
      case None => "succeeded"
    }
    val attrs = Attributes.builder()
      .put("spark.stage.id", info.stageId.toLong)
      .put("spark.stage.attempt.id", info.attemptNumber().toLong)
      .put("spark.stage.status", status)
    spanManager.flatMap(_.getStageRunContext(info.stageId, info.attemptNumber())).foreach(_.putAttributes(attrs))
    val builtAttrs = attrs.build()

    // Duration
    for {
      submitTime <- info.submissionTime
      completeTime <- info.completionTime
    } {
      registry.stageDuration.record((completeTime - submitTime).toDouble, builtAttrs)
    }

    // Task counts
    registry.stageTasksCompleted.add(info.numTasks.toLong, builtAttrs)

    // Stage count
    registry.stageCount.add(1L, builtAttrs)

    // Flush stage accumulators
    val acc = stageAccumulators.remove((info.stageId, info.attemptNumber()))
    if (acc != null) {
      val v = acc.inputBytes.get()
      if (v > 0) registry.stageInputBytes.add(v, builtAttrs)
      val o = acc.outputBytes.get()
      if (o > 0) registry.stageOutputBytes.add(o, builtAttrs)
      val sr = acc.shuffleReadBytes.get()
      if (sr > 0) registry.stageShuffleReadBytes.add(sr, builtAttrs)
      val sw = acc.shuffleWriteBytes.get()
      if (sw > 0) registry.stageShuffleWriteBytes.add(sw, builtAttrs)
      val ir = acc.inputRecords.get()
      if (ir > 0) registry.stageInputRecords.add(ir, builtAttrs)
      val or = acc.outputRecords.get()
      if (or > 0) registry.stageOutputRecords.add(or, builtAttrs)
      val srr = acc.shuffleReadRecords.get()
      if (srr > 0) registry.stageShuffleReadRecords.add(srr, builtAttrs)
      val swr = acc.shuffleWriteRecords.get()
      if (swr > 0) registry.stageShuffleWriteRecords.add(swr, builtAttrs)
    }
  }

  def recordTaskMetrics(event: SparkListenerTaskEnd): Unit = {
    val taskInfo = event.taskInfo
    // Use only stage-level attributes to bound metric cardinality.
    // Per-executor/host attributes create O(stages * executors) time series
    // which causes memory pressure in the PeriodicMetricReader at scale.
    val taskAttrs = Attributes.builder()
      .put("spark.stage.id", event.stageId.toLong)
      .put("spark.stage.attempt.id", event.stageAttemptId.toLong)
      .put("spark.task.failed", taskInfo.failed)
    spanManager.flatMap(_.getStageRunContext(event.stageId, event.stageAttemptId)).foreach(_.putAttributes(taskAttrs))
    val builtTaskAttrs = taskAttrs.build()

    // Duration
    val durationMs = taskInfo.duration
    registry.taskDuration.record(durationMs.toDouble, builtTaskAttrs)

    // Failed task counter
    if (taskInfo.failed) {
      registry.stageTasksFailed.add(1L, builtTaskAttrs)
    }

    // Task metrics (nullable)
    val metrics = event.taskMetrics
    if (metrics != null) {
      val acc = getAccumulator(event.stageId, event.stageAttemptId)

      registry.taskJvmGcTime.record(metrics.jvmGCTime.toDouble, builtTaskAttrs)

      val shuffleRead = metrics.shuffleReadMetrics
      if (shuffleRead.totalBytesRead > 0) {
        registry.taskShuffleReadBytes.add(shuffleRead.totalBytesRead, builtTaskAttrs)
        acc.shuffleReadBytes.addAndGet(shuffleRead.totalBytesRead)
      }
      if (shuffleRead.recordsRead > 0) {
        acc.shuffleReadRecords.addAndGet(shuffleRead.recordsRead)
      }
      if (shuffleRead.fetchWaitTime > 0) {
        registry.taskShuffleFetchWaitTime.record(shuffleRead.fetchWaitTime.toDouble, builtTaskAttrs)
      }

      val shuffleWrite = metrics.shuffleWriteMetrics
      if (shuffleWrite.bytesWritten > 0) {
        registry.taskShuffleWriteBytes.add(shuffleWrite.bytesWritten, builtTaskAttrs)
        acc.shuffleWriteBytes.addAndGet(shuffleWrite.bytesWritten)
      }
      if (shuffleWrite.recordsWritten > 0) {
        acc.shuffleWriteRecords.addAndGet(shuffleWrite.recordsWritten)
      }

      if (metrics.inputMetrics.bytesRead > 0) {
        registry.taskInputBytes.add(metrics.inputMetrics.bytesRead, builtTaskAttrs)
        acc.inputBytes.addAndGet(metrics.inputMetrics.bytesRead)
      }
      if (metrics.inputMetrics.recordsRead > 0) {
        acc.inputRecords.addAndGet(metrics.inputMetrics.recordsRead)
      }

      if (metrics.outputMetrics.bytesWritten > 0) {
        registry.taskOutputBytes.add(metrics.outputMetrics.bytesWritten, builtTaskAttrs)
        acc.outputBytes.addAndGet(metrics.outputMetrics.bytesWritten)
      }
      if (metrics.outputMetrics.recordsWritten > 0) {
        acc.outputRecords.addAndGet(metrics.outputMetrics.recordsWritten)
      }

      if (metrics.diskBytesSpilled > 0) {
        registry.stageShuffleSpillDisk.add(metrics.diskBytesSpilled, builtTaskAttrs)
      }
    }
  }

  def executorAdded(executorId: String): Unit = {
    val attrs = Attributes.builder()
      .put("spark.executor.id", executorId)
      .build()
    registry.executorCount.add(1L, attrs)
  }

  def executorRemoved(executorId: String): Unit = {
    val attrs = Attributes.builder()
      .put("spark.executor.id", executorId)
      .build()
    registry.executorCount.add(-1L, attrs)
  }
}
