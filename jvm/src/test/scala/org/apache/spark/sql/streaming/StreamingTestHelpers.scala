package org.apache.spark.sql.streaming

import org.apache.spark.sql.Row

import java.util.{Collections, HashMap => JHashMap, Map => JMap, UUID}

/** Test helper to construct StreamingQueryListener events with private[sql] constructors. */
object StreamingTestHelpers {

  def createQueryStartedEvent(
      id: UUID = UUID.randomUUID(),
      runId: UUID = UUID.randomUUID(),
      name: String = "test-query",
      timestamp: String = "2024-01-01T00:00:00.000Z"
  ): StreamingQueryListener.QueryStartedEvent =
    new StreamingQueryListener.QueryStartedEvent(id, runId, name, timestamp)

  def createQueryProgressEvent(
      id: UUID = UUID.randomUUID(),
      runId: UUID = UUID.randomUUID(),
      name: String = "test-query",
      batchId: Long = 1L,
      batchDuration: Long = 1000L,
      inputRowsPerSecond: Double = 100.0,
      processedRowsPerSecond: Double = 200.0,
      numInputRows: Long = 1000L,
      stateMemoryBytes: Long = 0L,
      stateNumRows: Long = 0L,
      sinkDescription: String = "test-sink",
      sinkOutputRows: Long = 500L,
      sources: Array[SourceProgress] = null
  ): StreamingQueryListener.QueryProgressEvent = {
    val durationMs = new JHashMap[String, java.lang.Long]()
    durationMs.put("addBatch", java.lang.Long.valueOf(800L))
    durationMs.put("queryPlanning", java.lang.Long.valueOf(200L))

    val eventTime = new JHashMap[String, String]()
    eventTime.put("watermark", "2024-01-01T00:00:00.000Z")

    val stateOps = if (stateMemoryBytes > 0 || stateNumRows > 0) {
      Array(new StateOperatorProgress(
        "stateStoreSave", stateNumRows, 0L, 0L, 0L, 0L, 0L,
        stateMemoryBytes, 0L, 1L, 1L, Collections.emptyMap()
      ))
    } else {
      Array.empty[StateOperatorProgress]
    }

    val actualSources = if (sources != null) sources else Array(new SourceProgress(
      "test-source", "0", "100", "100",
      numInputRows, inputRowsPerSecond, processedRowsPerSecond,
      Collections.emptyMap[String, String]()
    ))

    val sink = new SinkProgress(sinkDescription, sinkOutputRows)

    val progress = new StreamingQueryProgress(
      id, runId, name, "2024-01-01T00:00:00.000Z",
      batchId, batchDuration, durationMs, eventTime,
      stateOps, actualSources, sink,
      Collections.emptyMap[String, Row]()
    )

    new StreamingQueryListener.QueryProgressEvent(progress)
  }

  def createSourceProgress(
      description: String = "test-source",
      startOffset: String = "0",
      endOffset: String = "100",
      latestOffset: String = "100",
      numInputRows: Long = 1000L,
      inputRowsPerSecond: Double = 100.0,
      processedRowsPerSecond: Double = 200.0
  ): SourceProgress = {
    new SourceProgress(
      description, startOffset, endOffset, latestOffset,
      numInputRows, inputRowsPerSecond, processedRowsPerSecond,
      Collections.emptyMap[String, String]()
    )
  }

  def createQueryIdleEvent(
      id: UUID = UUID.randomUUID(),
      runId: UUID = UUID.randomUUID(),
      timestamp: String = "2024-01-01T00:00:00.000Z"
  ): StreamingQueryListener.QueryIdleEvent =
    new StreamingQueryListener.QueryIdleEvent(id, runId, timestamp)

  def createQueryTerminatedEvent(
      id: UUID = UUID.randomUUID(),
      runId: UUID = UUID.randomUUID(),
      exception: Option[String] = None,
      errorClassOnException: Option[String] = None
  ): StreamingQueryListener.QueryTerminatedEvent =
    new StreamingQueryListener.QueryTerminatedEvent(id, runId, exception, errorClassOnException)
}
