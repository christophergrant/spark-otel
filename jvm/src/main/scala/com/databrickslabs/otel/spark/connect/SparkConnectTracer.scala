package com.databrickslabs.otel.spark.connect

import io.grpc._
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.logs.{Logger, Severity}
import io.opentelemetry.api.metrics.{DoubleHistogram, Meter}
import io.opentelemetry.api.trace.{Span, StatusCode, Tracer}

import java.time.Instant
import java.util.concurrent.TimeUnit
import scala.language.existentials

/**
 * gRPC ClientInterceptor for Spark Connect that creates OTel spans for
 * each ExecutePlan call — capturing operation IDs, execution metrics,
 * and Databricks response headers.
 *
 * For Databricks Serverless where there is no JVM SparkListener.
 *
 * Usage from a Scala notebook on serverless:
 * {{{
 * // Load the assembly JAR via spark.addArtifact or cluster libraries
 * com.databrickslabs.otel.spark.connect.SparkConnectTracer.install(spark)
 * }}}
 */
class SparkConnectTracer(tracer: Tracer, logger: Logger, queryDuration: DoubleHistogram)
    extends ClientInterceptor {

  override def interceptCall[ReqT, RespT](
      method: MethodDescriptor[ReqT, RespT],
      callOptions: CallOptions,
      next: Channel
  ): ClientCall[ReqT, RespT] = {
    val methodName = method.getBareMethodName
    // Only trace ExecutePlan (server-streaming query execution)
    if (methodName != "ExecutePlan" && methodName != "ReattachExecute") {
      return next.newCall(method, callOptions)
    }

    val span = tracer.spanBuilder(s"spark.connect.$methodName")
      .setAttribute("rpc.method", methodName)
      .startSpan()

    val delegate = next.newCall(method, callOptions)
    new TracedCall(delegate, span, methodName, logger, queryDuration)
  }
}

private class TracedCall[ReqT, RespT](
    delegate: ClientCall[ReqT, RespT],
    span: Span,
    methodName: String,
    logger: Logger,
    queryDuration: DoubleHistogram
) extends ForwardingClientCall.SimpleForwardingClientCall[ReqT, RespT](delegate) {

  private val startNanos = System.nanoTime()

  override def start(responseListener: ClientCall.Listener[RespT], headers: Metadata): Unit = {
    val tracedListener = new TracedListener(responseListener, span, startNanos, methodName, logger, queryDuration)
    super.start(tracedListener, headers)
  }

  override def sendMessage(message: ReqT): Unit = {
    // Extract fields from the protobuf request via reflection
    // (we don't have the proto classes at compile time)
    extractStringField(message, "operation_id").foreach(id =>
      span.setAttribute("spark.connect.operation_id", id)
    )
    extractStringField(message, "session_id").foreach(id =>
      span.setAttribute("spark.connect.session_id", id)
    )
    // Extract tags
    try {
      val tagsMethod = message.getClass.getMethod("getTagsList")
      val tags = tagsMethod.invoke(message).asInstanceOf[java.util.List[String]]
      if (!tags.isEmpty) {
        val tagStr = String.join(",", tags)
        span.setAttribute("spark.connect.tags", tagStr)
      }
    } catch { case _: Exception => }

    super.sendMessage(message)
  }

  private def extractStringField(obj: Any, fieldName: String): Option[String] = {
    try {
      val getter = obj.getClass.getMethod(s"get${fieldName.split("_").map(_.capitalize).mkString}")
      val value = getter.invoke(obj).asInstanceOf[String]
      if (value != null && value.nonEmpty) Some(value) else None
    } catch {
      case _: Exception =>
        try {
          val getter = obj.getClass.getMethod(fieldName)
          val value = getter.invoke(obj).asInstanceOf[String]
          if (value != null && value.nonEmpty) Some(value) else None
        } catch { case _: Exception => None }
    }
  }
}

private class TracedListener[RespT](
    delegate: ClientCall.Listener[RespT],
    span: Span,
    startNanos: Long,
    methodName: String,
    logger: Logger,
    queryDuration: DoubleHistogram
) extends ForwardingClientCallListener.SimpleForwardingClientCallListener[RespT](delegate) {

  @volatile private var operationId: String = _
  @volatile private var serverSessionId: String = _
  @volatile private var totalRows: Long = 0
  @volatile private var responseCount: Int = 0

  override def onHeaders(headers: Metadata): Unit = {
    // Capture Databricks response headers
    captureHeader(headers, "x-databricks-org-id")
    captureHeader(headers, "x-request-id")
    captureHeader(headers, "x-envoy-upstream-service-time")
    super.onHeaders(headers)
  }

  override def onMessage(message: RespT): Unit = {
    responseCount += 1
    // Extract operation_id from response
    extractString(message, "getOperationId").foreach { id =>
      if (operationId == null) {
        operationId = id
        span.setAttribute("spark.connect.operation_id", id)
      }
    }
    extractString(message, "getServerSideSessionId").foreach { id =>
      if (serverSessionId == null) {
        serverSessionId = id
        span.setAttribute("spark.connect.server_session_id", id)
      }
    }

    // Try to get arrow batch row count
    try {
      val hasField = message.getClass.getMethod("hasArrowBatch")
      if (hasField.invoke(message).asInstanceOf[Boolean]) {
        val getBatch = message.getClass.getMethod("getArrowBatch")
        val batch = getBatch.invoke(message)
        val getRowCount = batch.getClass.getMethod("getRowCount")
        totalRows += getRowCount.invoke(batch).asInstanceOf[Long]
      }
    } catch { case _: Exception => }

    // Extract plan metrics from the response
    try {
      val hasMetrics = message.getClass.getMethod("hasMetrics")
      if (hasMetrics.invoke(message).asInstanceOf[Boolean]) {
        val getMetrics = message.getClass.getMethod("getMetrics")
        val metrics = getMetrics.invoke(message)
        val getList = metrics.getClass.getMethod("getMetricsList")
        val metricsList = getList.invoke(metrics).asInstanceOf[java.util.List[_]]
        val it = metricsList.iterator()
        while (it.hasNext) {
          val m = it.next()
          val getName = m.getClass.getMethod("getName")
          val name = getName.invoke(m).asInstanceOf[String]
          val getMap = m.getClass.getMethod("getExecutionMetricsMap")
          val map = getMap.invoke(m).asInstanceOf[java.util.Map[String, _]]
          val entries = map.entrySet().iterator()
          while (entries.hasNext) {
            val e = entries.next()
            val key = e.getKey.asInstanceOf[String]
            val metricValue = e.getValue
            try {
              val getValue = metricValue.getClass.getMethod("getValue")
              val v = getValue.invoke(metricValue).asInstanceOf[Long]
              val attrName = s"spark.plan.${name}.${key}".replace(" ", "_").take(128)
              span.setAttribute(attrName, v)
            } catch { case _: Exception => }
          }
        }
      }
    } catch { case _: Exception => }

    super.onMessage(message)
  }

  override def onClose(status: Status, trailers: Metadata): Unit = {
    val durationMs = (System.nanoTime() - startNanos).toDouble / 1_000_000.0

    span.setAttribute("spark.connect.duration_ms", durationMs)
    span.setAttribute("spark.connect.response_count", responseCount.toLong)
    span.setAttribute("spark.connect.total_rows", totalRows)

    // Capture Databricks trailing metadata
    captureTrailer(trailers, "x-databricks-operation-id")
    captureTrailer(trailers, "x-databricks-sql-state")
    captureTrailer(trailers, "x-databricks-last-seen-server-session-version")

    if (status.isOk) {
      span.setStatus(StatusCode.OK)
    } else {
      span.setStatus(StatusCode.ERROR, status.getDescription)
    }
    span.end()

    // Record duration metric
    val attrs = Attributes.builder()
    if (operationId != null) attrs.put("spark.connect.operation_id", operationId)
    attrs.put("rpc.method", methodName)
    queryDuration.record(durationMs, attrs.build())

    // Emit log record
    val logAttrs = Attributes.builder()
      .put("event.name", s"spark.connect.$methodName")
      .put("spark.connect.duration_ms", durationMs.toLong)
      .put("spark.connect.total_rows", totalRows)
    if (operationId != null) logAttrs.put("spark.connect.operation_id", operationId)
    if (!status.isOk) logAttrs.put("spark.connect.error", status.getDescription)

    logger.logRecordBuilder()
      .setSeverity(if (status.isOk) Severity.INFO else Severity.ERROR)
      .setSeverityText(if (status.isOk) "INFO" else "ERROR")
      .setBody(s"$methodName ${if (operationId != null) operationId else ""} ${durationMs.toLong}ms ${totalRows}rows")
      .setTimestamp(Instant.now())
      .setAllAttributes(logAttrs.build())
      .emit()

    super.onClose(status, trailers)
  }

  private def captureHeader(headers: Metadata, name: String): Unit = {
    try {
      val key = Metadata.Key.of(name, Metadata.ASCII_STRING_MARSHALLER)
      val value = headers.get(key)
      if (value != null) span.setAttribute(s"spark.connect.response.header.$name", value)
    } catch { case _: Exception => }
  }

  private def captureTrailer(trailers: Metadata, name: String): Unit = {
    try {
      val key = Metadata.Key.of(name, Metadata.ASCII_STRING_MARSHALLER)
      val value = trailers.get(key)
      if (value != null) span.setAttribute(s"spark.connect.response.trailer.$name", value)
    } catch { case _: Exception => }
  }

  private def extractString(obj: Any, methodName: String): Option[String] = {
    try {
      val m = obj.getClass.getMethod(methodName)
      val v = m.invoke(obj).asInstanceOf[String]
      if (v != null && v.nonEmpty) Some(v) else None
    } catch { case _: Exception => None }
  }
}
