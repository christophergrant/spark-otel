package com.databrickslabs.otel.spark.testutil;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.SparkSession;

/** Test-only helper used by local PySpark e2e validation. */
public final class JvmExecutorLogWorkload {
  private JvmExecutorLogWorkload() {}

  public static long run(SparkSession spark, String marker) {
    List<Integer> values = Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16);
    return JavaSparkContext.fromSparkContext(spark.sparkContext())
        .parallelize(values, 4)
        .mapPartitions(new LogOncePerPartition(marker))
        .count();
  }

  private static final class LogOncePerPartition
      implements FlatMapFunction<Iterator<Integer>, Integer>, Serializable {
    private final String marker;

    private LogOncePerPartition(String marker) {
      this.marker = marker;
    }

    @Override
    public Iterator<Integer> call(Iterator<Integer> input) {
      LogManager.getLogger("spark.otel.local.e2e.jvm.executor").error(marker);
      return input;
    }
  }
}
