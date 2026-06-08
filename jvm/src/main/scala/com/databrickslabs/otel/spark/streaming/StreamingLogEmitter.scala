package com.databrickslabs.otel.spark.streaming

import io.opentelemetry.api.common.{Attributes, AttributesBuilder}
import io.opentelemetry.api.logs.{Logger, Severity}
import org.apache.spark.sql.streaming.StreamingQueryListener._
import org.apache.spark.sql.streaming.StreamingQueryProgress

import java.time.Instant

class StreamingLogEmitter(logger: Logger) {

  def emitQueryStarted(event: QueryStartedEvent): Unit = {
    val attrs = baseAttributes(event.id.toString, event.runId.toString, event.name)
      .put("event.name", "streaming.query.started")
      .build()

    val body = s"""{"id":"${event.id}","runId":"${event.runId}",""" +
      s""""name":${jsonStr(event.name)},"timestamp":"${event.timestamp}"}"""
    emit(body, Severity.INFO, "INFO", attrs, parseTimestamp(event.timestamp))
  }

  def emitQueryProgress(event: QueryProgressEvent): Unit = {
    val progress = event.progress
    val attrsBuilder = baseAttributes(progress.id.toString, progress.runId.toString, progress.name)
      .put("event.name", "streaming.query.progress")
      .put("spark.streaming.batch_id", progress.batchId)
      .put("spark.streaming.batch_duration_ms", progress.batchDuration)
      .put("spark.streaming.input_rows_per_second", progress.inputRowsPerSecond)
      .put("spark.streaming.processed_rows_per_second", progress.processedRowsPerSecond)
      .put("spark.streaming.num_input_rows", progress.numInputRows)

    // Duration breakdown per phase (normalize camelCase keys to snake_case)
    if (progress.durationMs != null) {
      progress.durationMs.forEach { (phase, duration) =>
        val snakePhase = phase.replaceAll("([a-z])([A-Z])", "$1_$2").toLowerCase
        attrsBuilder.put(s"spark.streaming.duration.${snakePhase}_ms", duration.longValue())
      }
    }

    // Watermark
    if (progress.eventTime != null && progress.eventTime.containsKey("watermark")) {
      attrsBuilder.put("spark.streaming.watermark", progress.eventTime.get("watermark"))
    }

    // State operator summary
    if (progress.stateOperators != null && progress.stateOperators.nonEmpty) {
      var totalMemory = 0L
      var totalRows = 0L
      progress.stateOperators.foreach { op =>
        totalMemory += op.memoryUsedBytes
        totalRows += op.numRowsTotal
      }
      attrsBuilder.put("spark.streaming.state.operator_count", progress.stateOperators.length.toLong)
      attrsBuilder.put("spark.streaming.state.total_memory_bytes", totalMemory)
      attrsBuilder.put("spark.streaming.state.total_rows", totalRows)
    }

    // Per-source detail
    if (progress.sources != null && progress.sources.nonEmpty) {
      attrsBuilder.put("spark.streaming.source_count", progress.sources.length.toLong)
      progress.sources.zipWithIndex.foreach { case (source, idx) =>
        val prefix = s"spark.streaming.source.$idx"
        attrsBuilder.put(s"$prefix.description", Option(source.description).getOrElse(""))
        attrsBuilder.put(s"$prefix.num_input_rows", source.numInputRows)
        attrsBuilder.put(s"$prefix.input_rows_per_second", source.inputRowsPerSecond)
      }
    }

    // Sink
    if (progress.sink != null) {
      attrsBuilder.put("spark.streaming.sink.description", progress.sink.description)
      if (progress.sink.numOutputRows >= 0) {
        attrsBuilder.put("spark.streaming.sink.num_output_rows", progress.sink.numOutputRows)
      }
    }

    emit(progress.json, Severity.INFO, "INFO", attrsBuilder.build(), parseTimestamp(progress.timestamp))
  }

  def emitQueryIdle(event: QueryIdleEvent): Unit = {
    val attrs = baseAttributes(event.id.toString, event.runId.toString)
      .put("event.name", "streaming.query.idle")
      .build()

    val body = s"""{"id":"${event.id}","runId":"${event.runId}","timestamp":"${event.timestamp}"}"""
    emit(body, Severity.INFO, "INFO", attrs, parseTimestamp(event.timestamp))
  }

  def emitQueryTerminated(event: QueryTerminatedEvent): Unit = {
    val hasException = event.exception.nonEmpty
    val attrsBuilder = baseAttributes(event.id.toString, event.runId.toString)
      .put("event.name", "streaming.query.terminated")

    event.exception.foreach(ex => attrsBuilder.put("spark.streaming.exception", ex))
    event.errorClassOnException.foreach(ec => attrsBuilder.put("spark.streaming.error_class", ec))

    val severity = if (hasException) Severity.ERROR else Severity.INFO
    val severityText = if (hasException) "ERROR" else "INFO"

    val body = s"""{"id":"${event.id}","runId":"${event.runId}",""" +
      s""""exception":${event.exception.map(e => s""""${escapeJson(e)}"""").getOrElse("null")}}"""
    emit(body, severity, severityText, attrsBuilder.build(), Instant.now())
  }

  private def baseAttributes(id: String, runId: String, name: String = null): AttributesBuilder = {
    val builder = Attributes.builder()
      .put("spark.streaming.query.id", id)
      .put("spark.streaming.query.run_id", runId)
    if (name != null) builder.put("spark.streaming.query.name", name)
    builder
  }

  private def emit(body: String, severity: Severity, severityText: String, attrs: Attributes, timestamp: Instant): Unit = {
    logger
      .logRecordBuilder()
      .setSeverity(severity)
      .setSeverityText(severityText)
      .setBody(body)
      .setTimestamp(timestamp)
      .setAllAttributes(attrs)
      .emit()
  }

  /** Parse Spark's streaming timestamp format (ISO-8601), falling back to now. */
  private def parseTimestamp(ts: String): Instant = {
    try { Instant.parse(ts) } catch { case _: Exception => Instant.now() }
  }

  private def jsonStr(s: String): String =
    if (s == null) "null" else s""""${escapeJson(s)}""""

  private def escapeJson(s: String): String =
    s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r")
}
