package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import org.apache.spark.scheduler.{SparkListenerApplicationEnd, SparkListenerApplicationStart}
import org.apache.spark.sql.SparkSession
import org.apache.spark.{SparkConf, TestHelpers}

/**
 * Local overhead benchmark for listener modes.
 *
 * Uses in-memory OTel exporters to isolate listener processing overhead from
 * external network/exporter latency.
 */
object LocalPerfBench {

  private val WarmupIterations = 2
  private val MeasuredIterations = 8
  private val Repetitions = 3

  private val Modes = Seq(
    ("baseline", None),
    ("standard", Some(modeConf("logs"))),
    ("hybrid", Some(modeConf("hybrid"))),
    ("full", Some(modeConf("full")))
  )

  def main(args: Array[String]): Unit = {
    val maxOverheadPct = parseMaxOverheadPct(args)
    val baselineRuns = scala.collection.mutable.ArrayBuffer.empty[Double]
    val modeRuns = scala.collection.mutable.Map.empty[String, scala.collection.mutable.ArrayBuffer[Double]]
    Modes.foreach { case (name, _) => modeRuns.put(name, scala.collection.mutable.ArrayBuffer.empty[Double]) }

    for (_ <- 1 to Repetitions) {
      Modes.foreach { case (name, confOpt) =>
        val ms = runOnce(confOpt)
        modeRuns(name) += ms
        if (name == "baseline") baselineRuns += ms
      }
    }

    val baselineAvg = avg(baselineRuns.toSeq)
    println(f"LocalPerfBench repetitions=$Repetitions measuredIterations=$MeasuredIterations")
    println(f"baseline avg_ms=$baselineAvg%.1f runs=${fmtRuns(baselineRuns.toSeq)}")
    val failures = Modes.filter(_._1 != "baseline").flatMap { case (name, _) =>
      val runs = modeRuns(name).toSeq
      val avgMs = avg(runs)
      val deltaPct = if (baselineAvg == 0.0) 0.0 else ((avgMs - baselineAvg) / baselineAvg) * 100.0
      println(f"$name%-8s avg_ms=$avgMs%.1f delta_vs_baseline=$deltaPct%+.2f%% runs=${fmtRuns(runs)}")
      maxOverheadPct.filter(deltaPct > _).map { maxPct =>
        f"$name overhead $deltaPct%.2f%% exceeded max $maxPct%.2f%%"
      }
    }

    if (failures.nonEmpty) {
      sys.error(failures.mkString("; "))
    }
  }

  private def parseMaxOverheadPct(args: Array[String]): Option[Double] = args.toList match {
    case Nil => None
    case "--max-overhead-pct" :: value :: Nil => Some(value.toDouble)
    case "--max-overhead-pct" :: Nil =>
      throw new IllegalArgumentException("--max-overhead-pct requires a numeric value")
    case other =>
      throw new IllegalArgumentException(s"Unknown LocalPerfBench arguments: ${other.mkString(" ")}")
  }

  private def runOnce(configOpt: Option[SparkConf]): Double = {
    var spark: SparkSession = null
    var otel: InMemoryOtel = null
    var processor: OtelEventProcessor = null
    try {
      spark = SparkSession.builder()
        .master("local[4]")
        .appName("local-perf-bench")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()

      if (configOpt.isDefined) {
        otel = new InMemoryOtel
        val cfg = ListenerConfig.fromSparkConf(configOpt.get)
        processor = OtelEventProcessor.forTesting(cfg, otel.setup)
        OtelHolder.set(otel.setup.logger, otel.setup.meter)
        spark.sparkContext.addSparkListener(processor)
        processor.onApplicationStart(
          SparkListenerApplicationStart(
            "local-perf-bench",
            Some(spark.sparkContext.applicationId),
            System.currentTimeMillis(),
            "benchmark",
            None
          )
        )
      }

      // Warm-up.
      for (_ <- 0 until WarmupIterations) runWorkload(spark)

      val t0 = System.nanoTime()
      for (_ <- 0 until MeasuredIterations) runWorkload(spark)
      drain(spark)
      val elapsedMs = (System.nanoTime() - t0).toDouble / 1e6
      elapsedMs
    } finally {
      if (processor != null) {
        processor.onApplicationEnd(SparkListenerApplicationEnd(System.currentTimeMillis()))
      }
      OtelHolder.clear()
      if (spark != null) spark.stop()
    }
  }

  private def runWorkload(spark: SparkSession): Unit = {
    import spark.implicits._

    // 1. Original: clean scan → filter → agg
    spark.range(0, 400000, 1, 16).where("id % 7 = 0").agg(org.apache.spark.sql.functions.sum("id")).collect()

    // 2. Original: groupBy
    spark.range(0, 250000, 1, 16).selectExpr("id % 100 as k").groupBy("k").count().collect()

    // 3. Original: equi-join
    val a = spark.range(0, 120000, 1, 8).toDF("id")
    val b = spark.range(0, 120000, 1, 8).toDF("id")
    a.join(b, "id").where("id % 13 = 0").count()

    // 4. Skewed join: 90% of rows map to key 0, causing a single-partition hotspot.
    //    This is the #1 pattern customers hit — one task takes 100x longer than peers.
    val skewed = spark.range(0, 200000, 1, 8).selectExpr(
      "id", "CASE WHEN rand() < 0.9 THEN 0 ELSE int(id % 1000) END AS join_key"
    )
    val dim = spark.range(0, 1000).selectExpr("id AS join_key", "'val' AS payload")
    skewed.join(dim, "join_key").groupBy("join_key").count().collect()

    // 5. Spill-heavy aggregation: wide groupBy with large state that exceeds executor memory.
    //    Forces disk spill on sort-based aggregation — common in under-provisioned clusters.
    spark.range(0, 500000, 1, 16)
      .selectExpr("id", "id % 50000 AS group_key", "cast(rand() * 1000 as double) AS value")
      .groupBy("group_key")
      .agg(
        org.apache.spark.sql.functions.sum("value"),
        org.apache.spark.sql.functions.avg("value"),
        org.apache.spark.sql.functions.collect_list("id")
      )
      .collect()

    // 6. Multi-stage shuffle cascade: two joins + aggregation producing 4+ stages.
    //    Exercises the shuffle dependency span links in SpanManager.
    val orders = spark.range(0, 300000, 1, 8).selectExpr(
      "id AS order_id", "int(rand() * 10000) AS customer_id", "rand() * 500 AS amount"
    )
    val customers = spark.range(0, 10000, 1, 4).selectExpr(
      "id AS customer_id", "int(rand() * 50) AS region_id"
    )
    val regions = spark.range(0, 50, 1, 2).selectExpr(
      "id AS region_id", "concat('region_', id) AS region_name"
    )
    orders
      .join(customers, "customer_id")
      .join(regions, "region_id")
      .groupBy("region_name")
      .agg(org.apache.spark.sql.functions.sum("amount"), org.apache.spark.sql.functions.count("order_id"))
      .collect()

    // 7. Explode + re-aggregate: array explosion creates massive row amplification
    //    then re-aggregates. Common in log/event processing pipelines.
    spark.range(0, 50000, 1, 8)
      .selectExpr("id", "array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10) AS items")
      .selectExpr("id", "explode(items) AS item")
      .groupBy("item")
      .agg(org.apache.spark.sql.functions.count("id"), org.apache.spark.sql.functions.sum("id"))
      .collect()
  }

  private def drain(spark: SparkSession): Unit = {
    TestHelpers.waitForListenerBus(spark.sparkContext, 10000L)
  }

  private def modeConf(taskMode: String): SparkConf = {
    new SparkConf()
      .set("spark.otel.task.mode", taskMode)
      .set("spark.otel.task.sampling.rate", "1.0")
      .set("spark.otel.task.sampling.firstN", "1000")
      .set("spark.otel.connection.validate", "false")
      .set("spark.otel.traces.enabled", "true")
      .set("spark.otel.logs.enabled", "true")
      .set("spark.otel.metrics.enabled", "true")
      .set("spark.otel.streaming.enabled", "false")
      .set("spark.otel.diag.enabled", "false")
      .set("spark.otel.debug.metrics.enabled", "false")
  }

  private def avg(xs: Seq[Double]): Double = if (xs.isEmpty) 0.0 else xs.sum / xs.size

  private def fmtRuns(xs: Seq[Double]): String = xs.map(v => f"$v%.1f").mkString("[", ", ", "]")
}
