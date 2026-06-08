package org.apache.spark

import org.apache.spark.executor.TaskMetrics
import org.apache.spark.scheduler.TaskInfo

/** Test helper to access private[spark] APIs from test code. */
object TestHelpers {

  /** Block until the live listener bus has drained all queued events. */
  def waitForListenerBus(sc: SparkContext, timeoutMs: Long = 5000L): Unit = {
    sc.listenerBus.waitUntilEmpty(timeoutMs)
  }
  def markTaskFailed(info: TaskInfo, time: Long): Unit = {
    info.markFinished(TaskState.FAILED, time)
  }

  def markTaskFinished(info: TaskInfo, time: Long): Unit = {
    info.markFinished(TaskState.FINISHED, time)
  }

  def createTaskKilled(reason: String): TaskEndReason = {
    TaskKilled(reason, Seq.empty, Seq.empty)
  }

  def createTaskMetrics(
      jvmGcTime: Long = 0L,
      executorRunTime: Long = 0L,
      peakExecutionMemory: Long = 0L,
      executorDeserializeTime: Long = 0L,
      resultSerializationTime: Long = 0L,
      shuffleBytesRead: Long = 0L,
      shuffleBytesWritten: Long = 0L,
      inputBytesRead: Long = 0L,
      outputBytesWritten: Long = 0L,
      diskBytesSpilled: Long = 0L,
      memoryBytesSpilled: Long = 0L,
      inputRecordsRead: Long = 0L,
      outputRecordsWritten: Long = 0L,
      shuffleRecordsRead: Long = 0L,
      shuffleRecordsWritten: Long = 0L
  ): TaskMetrics = {
    val metrics = new TaskMetrics()
    metrics.setJvmGCTime(jvmGcTime)
    metrics.setExecutorRunTime(executorRunTime)
    metrics.setPeakExecutionMemory(peakExecutionMemory)
    metrics.setExecutorDeserializeTime(executorDeserializeTime)
    metrics.setResultSerializationTime(resultSerializationTime)
    metrics.shuffleReadMetrics.incRemoteBytesRead(shuffleBytesRead)
    metrics.shuffleReadMetrics.incRecordsRead(shuffleRecordsRead)
    metrics.shuffleWriteMetrics.incBytesWritten(shuffleBytesWritten)
    metrics.shuffleWriteMetrics.incRecordsWritten(shuffleRecordsWritten)
    metrics.inputMetrics.incBytesRead(inputBytesRead)
    metrics.inputMetrics.incRecordsRead(inputRecordsRead)
    metrics.outputMetrics.setBytesWritten(outputBytesWritten)
    metrics.outputMetrics.setRecordsWritten(outputRecordsWritten)
    metrics.incDiskBytesSpilled(diskBytesSpilled)
    metrics.incMemoryBytesSpilled(memoryBytesSpilled)
    metrics
  }
}
