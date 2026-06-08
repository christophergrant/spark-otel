package com.databrickslabs.otel.spark.connect

import com.databrickslabs.otel.spark.{ListenerConfig, OtelSetup}
import io.grpc.{Channel, ClientInterceptors}
import io.opentelemetry.api.metrics.DoubleHistogram
import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

/**
 * Entry point for instrumenting Spark Connect sessions on Databricks Serverless.
 *
 * Uses reflection to access the gRPC channel from the SparkSession's internal
 * Connect client, wraps it with a [[SparkConnectTracer]] interceptor, and
 * replaces the stub.
 *
 * Usage from a Databricks Serverless Scala notebook:
 * {{{
 * // 1. Add the assembly JAR as a cluster library or artifact
 * // 2. Call install:
 * com.databrickslabs.otel.spark.connect.ConnectInstrumentation.install(spark)
 *
 * // All subsequent queries produce OTel spans, logs, and metrics
 * spark.sql("SELECT * FROM my_table").collect()
 * }}}
 */
object ConnectInstrumentation extends Logging {

  @volatile private var installed: Boolean = false

  /**
   * Install the gRPC interceptor on a Spark Connect session.
   *
   * Initializes an OTel SDK (exporter, tracer, logger, meter) from Spark config,
   * then installs a [[SparkConnectTracer]] as a gRPC ClientInterceptor.
   *
   * @param spark The active SparkSession (must be a Spark Connect session)
   */
  def install(spark: SparkSession): Unit = synchronized {
    if (installed) {
      logInfo("Already installed")
      return
    }

    val conf = buildSparkConf(spark)
    val config = ListenerConfig.fromSparkConf(conf)

    val appName = try { spark.conf.get("spark.app.name") } catch { case _: Exception => "spark-connect" }
    val appId = try { spark.conf.get("spark.app.id") } catch { case _: Exception => "unknown" }

    val otel = try {
      OtelSetup.createWithConf(config, appName, appId, sparkConf = Some(conf))
    } catch {
      case e: Exception =>
        logError(s"Failed to initialize OTel SDK: ${e.getMessage}", e)
        return
    }

    val queryDuration: DoubleHistogram = otel.meter
      .histogramBuilder("spark.connect.query.duration")
      .setDescription("Duration of Spark Connect ExecutePlan calls in milliseconds")
      .setUnit("ms")
      .build()

    val interceptor = new SparkConnectTracer(otel.tracer, otel.logger, queryDuration)

    try {
      installInterceptor(spark, interceptor)
      installed = true
      logInfo("gRPC interceptor installed successfully")
    } catch {
      case e: Exception =>
        logError(s"Failed to install interceptor: ${e.getMessage}", e)
        try { otel.shutdown() } catch { case _: Exception => }
    }
  }

  /**
   * Capture the runtime SparkConf so Databricks autodetection and other
   * bootstrap-only settings are preserved.
   */
  private[spark] def buildSparkConf(spark: SparkSession): SparkConf = {
    val conf = new SparkConf()

    try {
      val sparkContextConf = spark.sparkContext.getConf
      if (sparkContextConf != null) {
        conf.setAll(sparkContextConf.getAll)
      }
    } catch {
      case _: Exception =>
        // Spark Connect sessions may not expose a local SparkContext.
    }

    try {
      spark.conf.getAll.foreach { case (key, value) =>
        conf.set(key, value)
      }
    } catch {
      case _: Exception =>
        // Keep going with whatever conf we were able to collect.
    }

    conf
  }

  /**
   * Use reflection to find the gRPC channel in the SparkSession's Connect client,
   * wrap it with the interceptor, and replace the stub.
   */
  private def installInterceptor(spark: SparkSession, interceptor: SparkConnectTracer): Unit = {
    // Walk the object graph: SparkSession → client → channel
    // The exact field names depend on the Spark Connect client version.
    // We search by type rather than name to be resilient to refactoring.

    val client = findClient(spark)
    val (channelField, channel) = findChannel(client)
    val interceptedChannel = ClientInterceptors.intercept(channel, interceptor)

    // Find and replace the stub field(s). Stubs are created from channels.
    replaceStubs(client, channel, interceptedChannel)

    // Also update the channel field so any new stubs use the intercepted channel
    channelField.setAccessible(true)
    channelField.set(client, interceptedChannel)
  }

  /** Find the Connect client object from the SparkSession. */
  private def findClient(spark: SparkSession): AnyRef = {
    // Try known field/method names
    val candidates = Seq("client", "sparkConnectClient", "_client")
    for (name <- candidates) {
      try {
        val m = spark.getClass.getMethod(name)
        val result = m.invoke(spark)
        if (result != null) return result.asInstanceOf[AnyRef]
      } catch { case _: Exception => }
      try {
        val f = findField(spark.getClass, name)
        f.setAccessible(true)
        val result = f.get(spark)
        if (result != null) return result.asInstanceOf[AnyRef]
      } catch { case _: Exception => }
    }
    // Fall back: search all fields for something that has a Channel field
    val allFields = getAllFields(spark.getClass)
    for (f <- allFields) {
      f.setAccessible(true)
      try {
        val obj = f.get(spark)
        if (obj != null && hasChannelField(obj.getClass)) return obj.asInstanceOf[AnyRef]
      } catch { case _: Exception => }
    }
    throw new RuntimeException(
      s"Cannot find Spark Connect client in ${spark.getClass.getName}. " +
        s"Fields: ${allFields.map(_.getName).mkString(", ")}"
    )
  }

  /** Find the gRPC Channel field in an object. */
  private def findChannel(obj: AnyRef): (java.lang.reflect.Field, Channel) = {
    val allFields = getAllFields(obj.getClass)
    for (f <- allFields) {
      f.setAccessible(true)
      try {
        val value = f.get(obj)
        if (value != null && classOf[Channel].isAssignableFrom(value.getClass)) {
          return (f, value.asInstanceOf[Channel])
        }
      } catch { case _: Exception => }
    }
    throw new RuntimeException(
      s"Cannot find gRPC Channel in ${obj.getClass.getName}. " +
        s"Fields: ${allFields.map(f => s"${f.getName}:${f.getType.getSimpleName}").mkString(", ")}"
    )
  }

  /** Replace stub fields that reference the old channel with ones using the intercepted channel. */
  private def replaceStubs(obj: AnyRef, oldChannel: Channel, newChannel: Channel): Unit = {
    val allFields = getAllFields(obj.getClass)
    for (f <- allFields) {
      f.setAccessible(true)
      try {
        val value = f.get(obj)
        if (value != null && value.getClass.getName.contains("Stub")) {
          val stubClass = value.getClass
          // Create a new stub of the same type using the intercepted channel
          try {
            // gRPC stubs typically have withChannel(Channel)
            val newStubMethod = stubClass.getMethod("withChannel", classOf[Channel])
            val newStub = newStubMethod.invoke(value, newChannel)
            f.set(obj, newStub)
          } catch {
            case _: NoSuchMethodException =>
              // Try the outer class factory pattern: ServiceGrpc.newBlockingStub(channel)
              try {
                val enclosing = stubClass.getEnclosingClass
                if (enclosing != null) {
                  val factoryName = if (stubClass.getSimpleName.contains("Blocking")) "newBlockingStub"
                  else if (stubClass.getSimpleName.contains("Future")) "newFutureStub"
                  else "newStub"
                  val factory = enclosing.getMethod(factoryName, classOf[Channel])
                  val newStub = factory.invoke(null, newChannel)
                  f.set(obj, newStub)
                }
              } catch {
                case e: Exception =>
                  logWarning(s"Failed to replace stub ${stubClass.getSimpleName} via factory: ${e.getMessage}")
              }
          }
        }
      } catch { case _: Exception => }
    }
  }

  private[spark] def hasChannelField(cls: Class[_]): Boolean =
    getAllFields(cls).exists(f => classOf[Channel].isAssignableFrom(f.getType))

  private[spark] def findField(cls: Class[_], name: String): java.lang.reflect.Field = {
    var c: Class[_] = cls
    while (c != null) {
      try { return c.getDeclaredField(name) } catch { case _: NoSuchFieldException => }
      c = c.getSuperclass
    }
    throw new NoSuchFieldException(name)
  }

  private[spark] def getAllFields(cls: Class[_]): Seq[java.lang.reflect.Field] = {
    val buf = scala.collection.mutable.Buffer[java.lang.reflect.Field]()
    var c: Class[_] = cls
    while (c != null) {
      buf ++= c.getDeclaredFields
      c = c.getSuperclass
    }
    buf.toSeq
  }
}
