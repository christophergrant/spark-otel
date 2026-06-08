package com.databrickslabs.otel.spark.metrics

import io.opentelemetry.api.metrics._

class MetricsRegistry(meter: Meter) {

  val jobDuration: DoubleHistogram = meter
    .histogramBuilder("spark.job.duration")
    .setDescription("Duration of Spark jobs in milliseconds")
    .setUnit("ms")
    .build()

  val stageDuration: DoubleHistogram = meter
    .histogramBuilder("spark.stage.duration")
    .setDescription("Duration of Spark stages in milliseconds")
    .setUnit("ms")
    .build()

  val taskDuration: DoubleHistogram = meter
    .histogramBuilder("spark.task.duration")
    .setDescription("Duration of Spark tasks in milliseconds")
    .setUnit("ms")
    .build()

  val stageTasksCompleted: LongCounter = meter
    .counterBuilder("spark.stage.tasks.completed")
    .setDescription("Number of completed tasks per stage")
    .build()

  val stageTasksFailed: LongCounter = meter
    .counterBuilder("spark.stage.tasks.failed")
    .setDescription("Number of failed tasks per stage")
    .build()

  val taskShuffleReadBytes: LongCounter = meter
    .counterBuilder("spark.task.shuffle.read.bytes")
    .setDescription("Shuffle bytes read by tasks")
    .setUnit("By")
    .build()

  val taskShuffleWriteBytes: LongCounter = meter
    .counterBuilder("spark.task.shuffle.write.bytes")
    .setDescription("Shuffle bytes written by tasks")
    .setUnit("By")
    .build()

  val taskInputBytes: LongCounter = meter
    .counterBuilder("spark.task.input.bytes")
    .setDescription("Input bytes read by tasks")
    .setUnit("By")
    .build()

  val taskOutputBytes: LongCounter = meter
    .counterBuilder("spark.task.output.bytes")
    .setDescription("Output bytes written by tasks")
    .setUnit("By")
    .build()

  val executorCount: LongUpDownCounter = meter
    .upDownCounterBuilder("spark.executor.count")
    .setDescription("Number of active executors")
    .build()

  val stageShuffleSpillDisk: LongCounter = meter
    .counterBuilder("spark.stage.shuffle.spill.disk")
    .setDescription("Shuffle bytes spilled to disk")
    .setUnit("By")
    .build()

  val taskShuffleFetchWaitTime: DoubleHistogram = meter
    .histogramBuilder("spark.task.shuffle.fetch_wait_time")
    .setDescription("Time spent waiting for remote shuffle blocks")
    .setUnit("ms")
    .build()

  val taskJvmGcTime: DoubleHistogram = meter
    .histogramBuilder("spark.task.jvm_gc_time")
    .setDescription("JVM GC time during task")
    .setUnit("ms")
    .build()

  // --- Job/stage counters ---

  val jobCount: LongCounter = meter
    .counterBuilder("spark.job.count")
    .setDescription("Number of completed jobs")
    .build()

  val stageCount: LongCounter = meter
    .counterBuilder("spark.stage.count")
    .setDescription("Number of completed stages")
    .build()

  // --- Stage aggregate byte counters ---

  val stageInputBytes: LongCounter = meter
    .counterBuilder("spark.stage.input.bytes")
    .setDescription("Aggregate stage input bytes")
    .setUnit("By")
    .build()

  val stageOutputBytes: LongCounter = meter
    .counterBuilder("spark.stage.output.bytes")
    .setDescription("Aggregate stage output bytes")
    .setUnit("By")
    .build()

  val stageShuffleReadBytes: LongCounter = meter
    .counterBuilder("spark.stage.shuffle.read.bytes")
    .setDescription("Aggregate stage shuffle read bytes")
    .setUnit("By")
    .build()

  val stageShuffleWriteBytes: LongCounter = meter
    .counterBuilder("spark.stage.shuffle.write.bytes")
    .setDescription("Aggregate stage shuffle write bytes")
    .setUnit("By")
    .build()

  // --- Stage aggregate record counters ---

  val stageInputRecords: LongCounter = meter
    .counterBuilder("spark.stage.input.records")
    .setDescription("Aggregate stage input records read")
    .build()

  val stageOutputRecords: LongCounter = meter
    .counterBuilder("spark.stage.output.records")
    .setDescription("Aggregate stage output records written")
    .build()

  val stageShuffleReadRecords: LongCounter = meter
    .counterBuilder("spark.stage.shuffle.read.records")
    .setDescription("Aggregate stage shuffle records read")
    .build()

  val stageShuffleWriteRecords: LongCounter = meter
    .counterBuilder("spark.stage.shuffle.write.records")
    .setDescription("Aggregate stage shuffle records written")
    .build()
}
