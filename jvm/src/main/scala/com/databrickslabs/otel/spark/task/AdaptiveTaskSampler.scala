package com.databrickslabs.otel.spark.task

import com.databrickslabs.otel.spark.ListenerConfig

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.util.Random

/**
 * Smart task sampling for hybrid mode.
 *
 * Sampling criteria (in priority order):
 * 1. Always: failed tasks
 * 2. First-N: first `firstN` tasks per stage
 * 3. Outlier: duration > mean + 2*stddev (after 10+ samples, using Welford's algorithm)
 * 4. Probabilistic: random sampling at configured rate
 * 5. Circuit breaker: never exceed maxSpansPerStage
 */
class AdaptiveTaskSampler(config: ListenerConfig) {

  private val stageStates = new ConcurrentHashMap[(Int, Int), StageState]()

  def shouldEmitSpan(stageId: Int, attemptId: Int, failed: Boolean, durationMs: Long): Boolean = {
    val key = (stageId, attemptId)
    val state = stageStates.computeIfAbsent(key, _ => new StageState)

    // Update running stats (always, regardless of sampling decision)
    state.updateStats(durationMs)

    // Circuit breaker
    if (state.spanCount.get() >= config.maxTaskSpansPerStage) {
      return false
    }

    val shouldSample =
      failed ||
      state.taskCount.get() <= config.taskFirstN ||
      state.isOutlier(durationMs) ||
      Random.nextDouble() < config.taskSamplingRate

    if (shouldSample) {
      state.spanCount.incrementAndGet()
      true
    } else {
      false
    }
  }

  def cleanupStage(stageId: Int, attemptId: Int): Unit = {
    stageStates.remove((stageId, attemptId))
  }

  /** Per-stage running statistics using Welford's online algorithm.
   *  Not synchronized: all calls come from the single-threaded "otel" listener queue. */
  private class StageState {
    val taskCount = new AtomicInteger(0)
    val spanCount = new AtomicInteger(0)

    private var count: Long = 0L
    private var mean: Double = 0.0
    private var m2: Double = 0.0

    def updateStats(durationMs: Long): Unit = {
      taskCount.incrementAndGet()
      count += 1
      val delta = durationMs.toDouble - mean
      mean += delta / count
      val delta2 = durationMs.toDouble - mean
      m2 += delta * delta2
    }

    def isOutlier(durationMs: Long): Boolean = {
      if (count < 10) return false
      val variance = m2 / count
      val stddev = math.sqrt(variance)
      durationMs > mean + 2 * stddev
    }
  }
}
