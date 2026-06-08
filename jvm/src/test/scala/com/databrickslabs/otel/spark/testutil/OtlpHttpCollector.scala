package com.databrickslabs.otel.spark.testutil

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest
import io.opentelemetry.proto.common.v1.KeyValue
import io.opentelemetry.proto.logs.v1.LogRecord
import io.opentelemetry.proto.metrics.v1.Metric
import io.opentelemetry.proto.trace.v1.Span

import java.net.InetSocketAddress
import java.util.concurrent.{CopyOnWriteArrayList, Executors}
import scala.jdk.CollectionConverters._

/**
 * Lightweight OTLP HTTP collector for e2e tests.
 *
 * Starts an HTTP server on a random port, captures protobuf payloads
 * for /v1/traces, /v1/logs, /v1/metrics, and decodes them into
 * OpenTelemetry proto objects for assertion.
 */
class OtlpHttpCollector {

  private val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
  private val traceRequests = new CopyOnWriteArrayList[ExportTraceServiceRequest]()
  private val logRequests = new CopyOnWriteArrayList[ExportLogsServiceRequest]()
  private val metricRequests = new CopyOnWriteArrayList[ExportMetricsServiceRequest]()
  private val traceHeaders = new CopyOnWriteArrayList[Map[String, String]]()
  private val logHeaders = new CopyOnWriteArrayList[Map[String, String]]()
  private val metricHeaders = new CopyOnWriteArrayList[Map[String, String]]()

  server.createContext("/v1/traces", (exchange: HttpExchange) => {
    traceHeaders.add(requestHeaders(exchange))
    val body = exchange.getRequestBody.readAllBytes()
    if (body.nonEmpty) traceRequests.add(ExportTraceServiceRequest.parseFrom(body))
    respond(exchange)
  })

  server.createContext("/v1/logs", (exchange: HttpExchange) => {
    logHeaders.add(requestHeaders(exchange))
    val body = exchange.getRequestBody.readAllBytes()
    if (body.nonEmpty) logRequests.add(ExportLogsServiceRequest.parseFrom(body))
    respond(exchange)
  })

  server.createContext("/v1/metrics", (exchange: HttpExchange) => {
    metricHeaders.add(requestHeaders(exchange))
    val body = exchange.getRequestBody.readAllBytes()
    if (body.nonEmpty) metricRequests.add(ExportMetricsServiceRequest.parseFrom(body))
    respond(exchange)
  })

  server.setExecutor(Executors.newFixedThreadPool(2))

  def port: Int = server.getAddress.getPort
  def endpoint: String = s"http://127.0.0.1:$port"

  def start(): Unit = server.start()
  def stop(): Unit = server.stop(0)

  // --- Decoded data accessors ---

  def allSpans: Seq[Span] =
    traceRequests.asScala.flatMap { req =>
      req.getResourceSpansList.asScala.flatMap { rs =>
        rs.getScopeSpansList.asScala.flatMap(_.getSpansList.asScala)
      }
    }.toSeq

  def allTraceHeaders: Seq[Map[String, String]] =
    traceHeaders.asScala.toSeq

  def lastTraceHeaders: Map[String, String] =
    traceHeaders.asScala.lastOption.getOrElse(Map.empty)

  def allLogs: Seq[LogRecord] =
    logRequests.asScala.flatMap { req =>
      req.getResourceLogsList.asScala.flatMap { rl =>
        rl.getScopeLogsList.asScala.flatMap(_.getLogRecordsList.asScala)
      }
    }.toSeq

  def allLogHeaders: Seq[Map[String, String]] =
    logHeaders.asScala.toSeq

  def lastLogHeaders: Map[String, String] =
    logHeaders.asScala.lastOption.getOrElse(Map.empty)

  def allMetrics: Seq[Metric] =
    metricRequests.asScala.flatMap { req =>
      req.getResourceMetricsList.asScala.flatMap { rm =>
        rm.getScopeMetricsList.asScala.flatMap(_.getMetricsList.asScala)
      }
    }.toSeq

  def allMetricHeaders: Seq[Map[String, String]] =
    metricHeaders.asScala.toSeq

  def lastMetricHeaders: Map[String, String] =
    metricHeaders.asScala.lastOption.getOrElse(Map.empty)

  /** Extract resource attributes from the first trace request. */
  def resourceAttributes: Map[String, String] = {
    traceRequests.asScala.headOption.flatMap { req =>
      req.getResourceSpansList.asScala.headOption.map { rs =>
        rs.getResource.getAttributesList.asScala.map { kv =>
          kv.getKey -> kv.getValue.getStringValue
        }.toMap
      }
    }.getOrElse(Map.empty)
  }

  // --- Attribute helpers for proto Span ---

  def getStringAttr(span: Span, key: String): Option[String] =
    span.getAttributesList.asScala
      .find(_.getKey == key)
      .map(_.getValue.getStringValue)

  def getLongAttr(span: Span, key: String): Option[Long] =
    span.getAttributesList.asScala
      .find(_.getKey == key)
      .map(_.getValue.getIntValue)

  def getBoolAttr(span: Span, key: String): Option[Boolean] =
    span.getAttributesList.asScala
      .find(_.getKey == key)
      .map(_.getValue.getBoolValue)

  // --- Attribute helpers for proto LogRecord ---

  def getLogStringAttr(log: LogRecord, key: String): Option[String] =
    log.getAttributesList.asScala
      .find(_.getKey == key)
      .map(_.getValue.getStringValue)

  def getLogLongAttr(log: LogRecord, key: String): Option[Long] =
    log.getAttributesList.asScala
      .find(_.getKey == key)
      .map(_.getValue.getIntValue)

  // --- Hex conversion for trace/span IDs (proto bytes -> hex string) ---

  def traceIdHex(span: Span): String =
    span.getTraceId.toByteArray.map("%02x".format(_)).mkString

  def spanIdHex(span: Span): String =
    span.getSpanId.toByteArray.map("%02x".format(_)).mkString

  def parentSpanIdHex(span: Span): String =
    span.getParentSpanId.toByteArray.map("%02x".format(_)).mkString

  private def respond(exchange: HttpExchange): Unit = {
    exchange.sendResponseHeaders(200, 0)
    exchange.getResponseBody.close()
  }

  private def requestHeaders(exchange: HttpExchange): Map[String, String] =
    exchange.getRequestHeaders.asScala.view.mapValues(_.asScala.mkString(",")).toMap
}
