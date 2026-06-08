package com.databrickslabs.otel.spark.trace

import org.apache.spark.StageInfoHelper
import org.apache.spark.scheduler.{SparkListenerStageSubmitted, SparkListenerStageCompleted}

class StageSpanHandler(spanManager: SpanManager) {

  def onStageSubmitted(event: SparkListenerStageSubmitted): Unit = {
    val info = event.stageInfo
    val operators = StageInfoHelper.extractOperators(info)
    spanManager.startStageSpan(
      stageId = info.stageId,
      attemptId = info.attemptNumber(),
      name = info.name,
      numTasks = info.numTasks,
      operators = operators,
      parentStageIds = info.parentIds.toSeq
    )
  }

  def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
    val info = event.stageInfo
    val failureReason = info.failureReason
    val succeeded = failureReason.isEmpty

    val accumulables = extractAccumulables(info)
    val taskMetrics = extractTaskMetrics(info)

    // Compute Photon task-time coverage from SQL metric accumulables (Databricks only).
    // Photon reports timing in accumulables with names containing "photon" and "time".
    val photonPct = computePhotonTaskTimePct(info)
    val enriched = photonPct match {
      case Some(pct) => taskMetrics ++ accumulables + ("spark.sql.photon.task_time_pct" -> pct)
      case None => taskMetrics ++ accumulables
    }

    spanManager.endStageSpan(
      stageId = info.stageId,
      attemptId = info.attemptNumber(),
      succeeded = succeeded,
      failureReason = failureReason,
      accumulables = enriched
    )
    spanManager.cleanupStage(info.stageId, info.attemptNumber())
  }

  /** Extract SQL metrics from stage accumulables as sanitized attribute map. */
  private def extractAccumulables(info: org.apache.spark.scheduler.StageInfo): Map[String, Long] = {
    info.accumulables.flatMap { case (_, acc) =>
      for {
        name <- acc.name
        value <- acc.value
        numVal <- value match {
          case n: Number => Some(n.longValue())
          case _ => None
        }
        if numVal != 0L
      } yield sanitizeMetricName(name) -> numVal
    }.toMap
  }

  /** Extract stage-level metrics from TaskMetrics (spill, shuffle, I/O). */
  private def extractTaskMetrics(info: org.apache.spark.scheduler.StageInfo): Map[String, Long] = {
    val tm = info.taskMetrics
    if (tm == null) return Map.empty

    val attrs = Map.newBuilder[String, Long]

    // Spill
    val diskSpill = tm.diskBytesSpilled
    val memSpill = tm.memoryBytesSpilled
    if (diskSpill > 0) attrs += "spark.stage.spill.disk.bytes" -> diskSpill
    if (memSpill > 0) attrs += "spark.stage.spill.memory.bytes" -> memSpill

    // Shuffle write
    val shuffleWrite = tm.shuffleWriteMetrics
    if (shuffleWrite != null) {
      val writeBytes = shuffleWrite.bytesWritten
      if (writeBytes > 0) attrs += "spark.stage.shuffle.write.bytes" -> writeBytes
    }

    // Shuffle read — combined total (local + remote) plus split
    val shuffleRead = tm.shuffleReadMetrics
    if (shuffleRead != null) {
      val local = shuffleRead.localBytesRead
      val remote = shuffleRead.remoteBytesRead
      val total = shuffleRead.totalBytesRead
      if (total > 0) attrs += "spark.stage.shuffle.read.bytes" -> total
      if (local > 0) attrs += "spark.stage.shuffle.read.local.bytes" -> local
      if (remote > 0) attrs += "spark.stage.shuffle.read.remote.bytes" -> remote
    }

    // Input / output bytes
    val inputBytes = tm.inputMetrics.bytesRead
    val outputBytes = tm.outputMetrics.bytesWritten
    if (inputBytes > 0) attrs += "spark.stage.input.bytes" -> inputBytes
    if (outputBytes > 0) attrs += "spark.stage.output.bytes" -> outputBytes

    attrs.result()
  }

  /**
   * Compute Photon task-time percentage from stage accumulables.
   *
   * On Databricks with Photon enabled, SQL metrics include timing accumulables such as
   * "time in Photon" (or variants containing "photon" and "time") alongside total
   * "duration" or "task time" metrics. Returns the ratio as a percentage (0-100),
   * or None if Photon timing data is not present in this stage.
   */
  private def computePhotonTaskTimePct(info: org.apache.spark.scheduler.StageInfo): Option[Long] = {
    var photonTimeNs = 0L
    var totalTimeNs = 0L

    info.accumulables.foreach { case (_, acc) =>
      val name = acc.name.getOrElse("").toLowerCase
      val value = acc.value.flatMap {
        case n: Number => Some(n.longValue())
        case _ => None
      }.getOrElse(0L)

      if (value > 0) {
        if (name.contains("photon") && name.contains("time")) {
          photonTimeNs += value
        }
        if (name.contains("duration") || name == "time" ||
            (name.contains("task") && name.contains("time") && !name.contains("photon"))) {
          totalTimeNs += value
        }
      }
    }

    // If we found Photon time but no explicit total, use stage task duration as denominator
    if (photonTimeNs > 0 && totalTimeNs == 0) {
      val taskMs = info.taskMetrics
      if (taskMs != null) {
        totalTimeNs = taskMs.executorRunTime.toLong * 1000000L // ms → ns
      }
    }

    if (photonTimeNs > 0 && totalTimeNs > 0) {
      Some(math.min(100L, (photonTimeNs * 100) / totalTimeNs))
    } else {
      None
    }
  }

  /** Sanitize accumulator names to valid OTel attribute keys. */
  private def sanitizeMetricName(name: String): String = {
    val sanitized = name.toLowerCase
      .replaceAll("[^a-z0-9]+", "_")
      .stripPrefix("_")
      .stripSuffix("_")
    s"spark.sql.metric.$sanitized"
  }
}
