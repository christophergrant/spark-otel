package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.connect.SparkConnectTracer
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import io.grpc._
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

class SparkConnectTracerSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private var otel: InMemoryOtel = _

  override def beforeEach(): Unit = {
    otel = new InMemoryOtel
  }

  // ---- Mock Objects ----

  /** Mock request with reflection-compatible getter methods. */
  private class MockRequest(opId: String = "op-1", sessId: String = "sess-1", tags: java.util.List[String] = java.util.Collections.emptyList()) {
    def getOperationId: String = opId
    def getSessionId: String = sessId
    def getTagsList: java.util.List[String] = tags
  }

  /** Mock metric value with getValue. */
  private class MockMetricValue(v: Long) {
    def getValue: Long = v
  }

  /** Mock execution metric entry. */
  private class MockMetric(name: String, metricsMap: java.util.Map[String, MockMetricValue]) {
    def getName: String = name
    def getExecutionMetricsMap: java.util.Map[String, MockMetricValue] = metricsMap
  }

  /** Mock metrics container. */
  private class MockMetrics(list: java.util.List[MockMetric]) {
    def getMetricsList: java.util.List[MockMetric] = list
  }

  /** Mock arrow batch. */
  private class MockArrowBatch(rows: Long) {
    def getRowCount: Long = rows
  }

  /** Mock response with reflection-compatible getter methods. */
  private class MockResponse(
      opId: String = "op-resp",
      serverSessId: String = "srv-sess",
      arrowBatch: MockArrowBatch = null,
      metrics: MockMetrics = null
  ) {
    def getOperationId: String = opId
    def getServerSideSessionId: String = serverSessId
    def hasArrowBatch: Boolean = arrowBatch != null
    def getArrowBatch: MockArrowBatch = arrowBatch
    def hasMetrics: Boolean = metrics != null
    def getMetrics: MockMetrics = metrics
  }

  /** Stub Channel that returns a CapturingCall. */
  private class StubChannel(capturingCall: CapturingCall[_, _]) extends Channel {
    override def newCall[ReqT, RespT](method: MethodDescriptor[ReqT, RespT], options: CallOptions): ClientCall[ReqT, RespT] =
      capturingCall.asInstanceOf[ClientCall[ReqT, RespT]]
    override def authority(): String = "test-authority"
  }

  /** ClientCall that captures the response listener. */
  private class CapturingCall[ReqT, RespT] extends ClientCall[ReqT, RespT] {
    var listener: ClientCall.Listener[RespT] = _
    var sentMessages: List[ReqT] = Nil

    override def start(responseListener: ClientCall.Listener[RespT], headers: Metadata): Unit =
      listener = responseListener
    override def request(numMessages: Int): Unit = ()
    override def cancel(message: String, cause: Throwable): Unit = ()
    override def halfClose(): Unit = ()
    override def sendMessage(message: ReqT): Unit = sentMessages = sentMessages :+ message
  }

  private def makeMethod(name: String): MethodDescriptor[Any, Any] =
    MethodDescriptor.newBuilder()
      .setType(MethodDescriptor.MethodType.SERVER_STREAMING)
      .setFullMethodName(s"spark.connect.SparkConnectService/$name")
      .setRequestMarshaller(new NoOpMarshaller)
      .setResponseMarshaller(new NoOpMarshaller)
      .build()

  private class NoOpMarshaller extends io.grpc.MethodDescriptor.Marshaller[Any] {
    override def stream(value: Any): java.io.InputStream = new java.io.ByteArrayInputStream(Array.emptyByteArray)
    override def parse(stream: java.io.InputStream): Any = null
  }

  // ---- Tests ----

  test("non-Execute methods pass through without creating a span") {
    val tracer = new SparkConnectTracer(otel.setup.tracer, otel.setup.logger, otel.setup.meter.histogramBuilder("test").build())
    val capCall = new CapturingCall[Any, Any]
    val channel = new StubChannel(capCall)

    val method = makeMethod("Config")
    val result = tracer.interceptCall(method, CallOptions.DEFAULT, channel)

    // Should return the raw delegate (not a TracedCall)
    result shouldBe a[CapturingCall[_, _]]
    otel.spanExporter.getFinishedSpanItems.asScala shouldBe empty
  }

  test("ExecutePlan creates span with rpc.method attribute") {
    val histogram = otel.setup.meter.histogramBuilder("spark.connect.query.duration").setUnit("ms").build()
    val tracer = new SparkConnectTracer(otel.setup.tracer, otel.setup.logger, histogram)
    val capCall = new CapturingCall[Any, Any]
    val channel = new StubChannel(capCall)

    val method = makeMethod("ExecutePlan")
    val call = tracer.interceptCall(method, CallOptions.DEFAULT, channel)

    // Start the call to install the TracedListener
    call.start(new ClientCall.Listener[Any] {}, new Metadata())

    // Send a request with operation_id and session_id
    call.sendMessage(new MockRequest("op-42", "sess-99"))

    // Simulate close
    capCall.listener.onClose(Status.OK, new Metadata())

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 1
    spans.head.getName shouldBe "spark.connect.ExecutePlan"
    spans.head.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("rpc.method")) shouldBe "ExecutePlan"
  }

  test("ReattachExecute also creates span") {
    val histogram = otel.setup.meter.histogramBuilder("spark.connect.query.duration").setUnit("ms").build()
    val tracer = new SparkConnectTracer(otel.setup.tracer, otel.setup.logger, histogram)
    val capCall = new CapturingCall[Any, Any]
    val channel = new StubChannel(capCall)

    val method = makeMethod("ReattachExecute")
    val call = tracer.interceptCall(method, CallOptions.DEFAULT, channel)

    call.start(new ClientCall.Listener[Any] {}, new Metadata())
    capCall.listener.onClose(Status.OK, new Metadata())

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 1
    spans.head.getName shouldBe "spark.connect.ReattachExecute"
  }

  test("response listener captures operation_id, server_session_id, and row counts") {
    val histogram = otel.setup.meter.histogramBuilder("spark.connect.query.duration").setUnit("ms").build()
    val tracer = new SparkConnectTracer(otel.setup.tracer, otel.setup.logger, histogram)
    val capCall = new CapturingCall[Any, Any]
    val channel = new StubChannel(capCall)

    val call = tracer.interceptCall(makeMethod("ExecutePlan"), CallOptions.DEFAULT, channel)
    call.start(new ClientCall.Listener[Any] {}, new Metadata())
    call.sendMessage(new MockRequest())

    // Send responses with arrow batches
    capCall.listener.onMessage(new MockResponse(opId = "op-resp-1", arrowBatch = new MockArrowBatch(50)))
    capCall.listener.onMessage(new MockResponse(opId = "op-resp-1", arrowBatch = new MockArrowBatch(75)))
    capCall.listener.onClose(Status.OK, new Metadata())

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 1
    val attrs = spans.head.getAttributes
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.connect.operation_id")) shouldBe "op-resp-1"
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.connect.server_session_id")) shouldBe "srv-sess"
    attrs.get(io.opentelemetry.api.common.AttributeKey.longKey("spark.connect.total_rows")) shouldBe 125L
    attrs.get(io.opentelemetry.api.common.AttributeKey.longKey("spark.connect.response_count")) shouldBe 2L
  }

  test("metrics extraction from response sets spark.plan.* attributes") {
    val histogram = otel.setup.meter.histogramBuilder("spark.connect.query.duration").setUnit("ms").build()
    val tracer = new SparkConnectTracer(otel.setup.tracer, otel.setup.logger, histogram)
    val capCall = new CapturingCall[Any, Any]
    val channel = new StubChannel(capCall)

    val call = tracer.interceptCall(makeMethod("ExecutePlan"), CallOptions.DEFAULT, channel)
    call.start(new ClientCall.Listener[Any] {}, new Metadata())
    call.sendMessage(new MockRequest())

    val metricsMap = new java.util.HashMap[String, MockMetricValue]()
    metricsMap.put("number of output rows", new MockMetricValue(1000L))
    val metric = new MockMetric("Scan parquet", metricsMap)
    val metricsList = new java.util.ArrayList[MockMetric]()
    metricsList.add(metric)
    val mockMetrics = new MockMetrics(metricsList)
    val resp = new MockResponse(metrics = mockMetrics)

    capCall.listener.onMessage(resp)
    capCall.listener.onClose(Status.OK, new Metadata())

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 1
    val attrs = spans.head.getAttributes
    attrs.get(io.opentelemetry.api.common.AttributeKey.longKey("spark.plan.Scan_parquet.number_of_output_rows")) shouldBe 1000L
  }

  test("duration histogram recorded on close") {
    val histogram = otel.setup.meter.histogramBuilder("spark.connect.query.duration").setUnit("ms").build()
    val tracer = new SparkConnectTracer(otel.setup.tracer, otel.setup.logger, histogram)
    val capCall = new CapturingCall[Any, Any]
    val channel = new StubChannel(capCall)

    val call = tracer.interceptCall(makeMethod("ExecutePlan"), CallOptions.DEFAULT, channel)
    call.start(new ClientCall.Listener[Any] {}, new Metadata())
    call.sendMessage(new MockRequest())
    capCall.listener.onClose(Status.OK, new Metadata())

    val metrics = otel.metricReader.collectAllMetrics().asScala
    val hist = metrics.find(_.getName == "spark.connect.query.duration")
    hist shouldBe defined
  }

  test("log record emitted on close with INFO severity for success") {
    val histogram = otel.setup.meter.histogramBuilder("spark.connect.query.duration").setUnit("ms").build()
    val tracer = new SparkConnectTracer(otel.setup.tracer, otel.setup.logger, histogram)
    val capCall = new CapturingCall[Any, Any]
    val channel = new StubChannel(capCall)

    val call = tracer.interceptCall(makeMethod("ExecutePlan"), CallOptions.DEFAULT, channel)
    call.start(new ClientCall.Listener[Any] {}, new Metadata())
    call.sendMessage(new MockRequest("op-log", "sess-log"))
    capCall.listener.onClose(Status.OK, new Metadata())

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1
    logs.head.getSeverity.name should include("INFO")
    logs.head.getBodyValue.asString() should include("ExecutePlan")
  }

  test("error status and ERROR log on gRPC failure") {
    val histogram = otel.setup.meter.histogramBuilder("spark.connect.query.duration").setUnit("ms").build()
    val tracer = new SparkConnectTracer(otel.setup.tracer, otel.setup.logger, histogram)
    val capCall = new CapturingCall[Any, Any]
    val channel = new StubChannel(capCall)

    val call = tracer.interceptCall(makeMethod("ExecutePlan"), CallOptions.DEFAULT, channel)
    call.start(new ClientCall.Listener[Any] {}, new Metadata())
    call.sendMessage(new MockRequest())
    capCall.listener.onClose(Status.INTERNAL.withDescription("something broke"), new Metadata())

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 1
    spans.head.getStatus.getStatusCode.name shouldBe "ERROR"

    val logs = otel.logExporter.getFinishedLogRecordItems.asScala
    logs should have size 1
    logs.head.getSeverity.name should include("ERROR")
  }

  test("header and trailer capture for Databricks headers") {
    val histogram = otel.setup.meter.histogramBuilder("spark.connect.query.duration").setUnit("ms").build()
    val tracer = new SparkConnectTracer(otel.setup.tracer, otel.setup.logger, histogram)
    val capCall = new CapturingCall[Any, Any]
    val channel = new StubChannel(capCall)

    val call = tracer.interceptCall(makeMethod("ExecutePlan"), CallOptions.DEFAULT, channel)

    val headers = new Metadata()
    headers.put(Metadata.Key.of("x-databricks-org-id", Metadata.ASCII_STRING_MARSHALLER), "12345")
    headers.put(Metadata.Key.of("x-request-id", Metadata.ASCII_STRING_MARSHALLER), "req-abc")
    call.start(new ClientCall.Listener[Any] {}, headers)

    call.sendMessage(new MockRequest())

    // onHeaders is called by the TracedListener
    capCall.listener.onHeaders(headers)

    val trailers = new Metadata()
    trailers.put(Metadata.Key.of("x-databricks-operation-id", Metadata.ASCII_STRING_MARSHALLER), "dbr-op-1")
    capCall.listener.onClose(Status.OK, trailers)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 1
    val attrs = spans.head.getAttributes
    // Headers captured with actual header names
    val orgIdKey = io.opentelemetry.api.common.AttributeKey.stringKey("spark.connect.response.header.x-databricks-org-id")
    attrs.get(orgIdKey) shouldBe "12345"
    val reqIdKey = io.opentelemetry.api.common.AttributeKey.stringKey("spark.connect.response.header.x-request-id")
    attrs.get(reqIdKey) shouldBe "req-abc"
    // Trailer captured
    val trailerKey = io.opentelemetry.api.common.AttributeKey.stringKey("spark.connect.response.trailer.x-databricks-operation-id")
    attrs.get(trailerKey) shouldBe "dbr-op-1"
  }
}
