package com.databrickslabs.otel.spark.streaming

import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.{DoubleGauge, DoubleHistogram, LongCounter, Meter}
import org.apache.spark.sql.streaming.StreamingQueryProgress

import com.fasterxml.jackson.core.`type`.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper

import scala.util.Try

class StreamingMetricsRecorder(meter: Meter) {

  private val objectMapper = new ObjectMapper()

  private val inputRowsPerSecond: DoubleGauge = meter
    .gaugeBuilder("spark.streaming.input_rows_per_second")
    .setDescription("Input rows per second")
    .setUnit("{rows}/s")
    .build()

  private val processedRowsPerSecond: DoubleGauge = meter
    .gaugeBuilder("spark.streaming.processed_rows_per_second")
    .setDescription("Processed rows per second")
    .setUnit("{rows}/s")
    .build()

  private val batchDuration: DoubleHistogram = meter
    .histogramBuilder("spark.streaming.batch_duration")
    .setDescription("Streaming batch duration")
    .setUnit("ms")
    .build()

  private val stateMemoryUsed: DoubleGauge = meter
    .gaugeBuilder("spark.streaming.state.memory_used")
    .setDescription("Total state operator memory used")
    .setUnit("By")
    .build()

  private val stateRowsTotal: DoubleGauge = meter
    .gaugeBuilder("spark.streaming.state.rows_total")
    .setDescription("Total rows in state store")
    .setUnit("{rows}")
    .build()

  private val stateRowsUpdated: LongCounter = meter
    .counterBuilder("spark.streaming.state.rows_updated")
    .setDescription("Rows updated in state store per batch")
    .setUnit("{rows}")
    .build()

  private val stateRowsDroppedByWatermark: LongCounter = meter
    .counterBuilder("spark.streaming.state.rows_dropped_by_watermark")
    .setDescription("Rows dropped by watermark per batch")
    .setUnit("{rows}")
    .build()

  private val watermarkDelayMs: DoubleGauge = meter
    .gaugeBuilder("spark.streaming.watermark_delay")
    .setDescription("Delay between batch timestamp and watermark")
    .setUnit("ms")
    .build()

  // Per-source metrics
  private val sourceInputRowsPerSecond: DoubleGauge = meter
    .gaugeBuilder("spark.streaming.source.input_rows_per_second")
    .setDescription("Input rows per second per source")
    .setUnit("{rows}/s")
    .build()

  private val sourceInputRows: LongCounter = meter
    .counterBuilder("spark.streaming.source.input_rows")
    .setDescription("Total input rows per source")
    .setUnit("{rows}")
    .build()

  // Kafka lag
  private val sourceOffsetLag: DoubleGauge = meter
    .gaugeBuilder("spark.streaming.source.offset_lag")
    .setDescription("Partition-level offset lag (latestOffset - endOffset)")
    .setUnit("{offsets}")
    .build()

  // Sink metrics
  private val sinkOutputRows: LongCounter = meter
    .counterBuilder("spark.streaming.sink.output_rows")
    .setDescription("Total output rows written to sink")
    .setUnit("{rows}")
    .build()

  def record(progress: StreamingQueryProgress): Unit = {
    val attrs = Attributes.builder()
      .put("spark.streaming.query.id", progress.id.toString)
      .put("spark.streaming.query.run_id", progress.runId.toString)
      .put("spark.streaming.query.name", Option(progress.name).getOrElse(""))
      .build()

    inputRowsPerSecond.set(progress.inputRowsPerSecond, attrs)
    processedRowsPerSecond.set(progress.processedRowsPerSecond, attrs)
    batchDuration.record(progress.batchDuration.toDouble, attrs)

    if (progress.stateOperators != null && progress.stateOperators.nonEmpty) {
      val totalMemory = progress.stateOperators.map(_.memoryUsedBytes).sum
      stateMemoryUsed.set(totalMemory.toDouble, attrs)
      val totalRows = progress.stateOperators.map(_.numRowsTotal).sum
      stateRowsTotal.set(totalRows.toDouble, attrs)
      val updatedRows = progress.stateOperators.map(_.numRowsUpdated).sum
      if (updatedRows > 0) stateRowsUpdated.add(updatedRows, attrs)
      val droppedRows = progress.stateOperators.map(_.numRowsDroppedByWatermark).sum
      if (droppedRows > 0) stateRowsDroppedByWatermark.add(droppedRows, attrs)
    }

    // Watermark delay: batch timestamp - watermark
    if (progress.eventTime != null && progress.eventTime.containsKey("watermark")) {
      Try {
        val watermark = java.time.Instant.parse(progress.eventTime.get("watermark"))
        val batchTime = java.time.Instant.parse(progress.timestamp)
        val delayMs = java.time.Duration.between(watermark, batchTime).toMillis.toDouble
        if (delayMs >= 0) watermarkDelayMs.set(delayMs, attrs)
      }
    }

    // Per-source metrics
    if (progress.sources != null) {
      progress.sources.foreach { source =>
        val sourceAttrs = Attributes.builder()
          .put("spark.streaming.query.id", progress.id.toString)
          .put("spark.streaming.source.description", Option(source.description).getOrElse(""))
          .build()

        sourceInputRowsPerSecond.set(source.inputRowsPerSecond, sourceAttrs)
        sourceInputRows.add(source.numInputRows, sourceAttrs)

        // Kafka offset lag: latestOffset - endOffset per partition
        computeOffsetLag(source.latestOffset, source.endOffset).foreach { case (topic, partition, lag) =>
          val lagAttrs = Attributes.builder()
            .put("spark.streaming.query.id", progress.id.toString)
            .put("spark.streaming.source.description", Option(source.description).getOrElse(""))
            .put("messaging.destination.name", topic)
            .put("messaging.kafka.destination.partition", partition.toLong)
            .build()
          sourceOffsetLag.set(lag.toDouble, lagAttrs)
        }
      }
    }

    // Sink output rows
    if (progress.sink != null && progress.sink.numOutputRows >= 0) {
      val sinkAttrs = Attributes.builder()
        .put("spark.streaming.query.id", progress.id.toString)
        .put("spark.streaming.sink.description", Option(progress.sink.description).getOrElse(""))
        .build()
      sinkOutputRows.add(progress.sink.numOutputRows, sinkAttrs)
    }
  }

  /**
   * Parse Kafka offset JSON and compute per-partition lag.
   *
   * Offset format: `{"topic1":{"0":100,"1":200},"topic2":{"0":50}}`
   *
   * Returns Seq of (topic, partition, lag) tuples.
   */
  private[spark] def computeOffsetLag(
      latestOffsetJson: String,
      endOffsetJson: String
  ): Seq[(String, Int, Long)] = {
    if (latestOffsetJson == null || endOffsetJson == null) return Seq.empty
    (for {
      latestMap <- parseOffsetJson(latestOffsetJson)
      endMap <- parseOffsetJson(endOffsetJson)
    } yield {
      latestMap.flatMap { case (topic, partitions) =>
        partitions.flatMap { case (partition, latestOffset) =>
          endMap.get(topic).flatMap(_.get(partition)).map { endOffset =>
            (topic, partition, latestOffset - endOffset)
          }
        }
      }.toSeq
    }).getOrElse(Seq.empty)
  }

  /** Parse Kafka-style offset JSON: {"topic":{"partition":offset,...},...} */
  private def parseOffsetJson(json: String): Option[Map[String, Map[Int, Long]]] = {
    Try {
      import scala.jdk.CollectionConverters._
      val typeRef = new TypeReference[java.util.Map[String, java.util.Map[String, java.lang.Long]]]() {}
      val parsed = objectMapper.readValue(json, typeRef)
      val result = parsed.asScala.map { case (topic, partitions) =>
        topic -> partitions.asScala.map { case (partition, offset) =>
          partition.toInt -> offset.toLong
        }.toMap
      }.toMap
      Some(result)
    }.toOption.flatten
  }
}
