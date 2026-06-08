package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.metrics.OtelHolder
import com.databrickslabs.otel.spark.trace.SpanManager
import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.api.logs.Severity
import io.opentelemetry.context.Context
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.QueryExecution
import org.scalatest.concurrent.Eventually
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters._

class OtelQueryExecutionListenerSuite extends AnyFunSuite with Matchers with BeforeAndAfterAll with Eventually {

  @volatile private var spark: SparkSession = _
  private var otel: InMemoryOtel = _

  override def beforeAll(): Unit = {
    otel = new InMemoryOtel
    OtelHolder.set(otel.setup.logger, otel.setup.meter)

    spark = SparkSession.builder()
      .master("local[1]")
      .appName("qel-test")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    OtelHolder.clear()
    if (spark != null) spark.stop()
  }

  private def defaultConf: SparkConf = new SparkConf()
    .set("spark.otel.logs.enabled", "true")

  private def getQueryExecution: QueryExecution = {
    spark.range(1).queryExecution
  }

  private def awaitLogs(count: Int) = eventually(timeout(Span(4, Seconds)), interval(Span(50, Millis))) {
    val logs = otel.logExporter.getFinishedLogRecordItems.asScala.toSeq
    logs should have size count
    logs
  }

  test("onSuccess emits INFO log with correct attributes") {
    otel.reset()
    val listener = new OtelQueryExecutionListener(defaultConf)
    val qe = getQueryExecution

    listener.onSuccess("collect", qe, 5_000_000L)

    val logs = awaitLogs(1)

    val log = logs.head
    log.getSeverity shouldBe Severity.INFO
    log.getSeverityText shouldBe "INFO"

    val attrs = log.getAttributes
    attrs.get(AttributeKey.stringKey("event.name")) shouldBe "sql.query.success"
    attrs.get(AttributeKey.stringKey("spark.sql.action")) shouldBe "collect"
    attrs.get(AttributeKey.longKey("spark.sql.duration_ns")) shouldBe 5_000_000L

    // Body should contain the simple plan string
    log.getBodyValue.asString() should not be empty
  }

  test("onSuccess uses SQL span context even after the span has ended") {
    otel.reset()
    val qe = getQueryExecution
    val spanManager = new SpanManager(otel.setup.tracer)
    OtelHolder.set(otel.setup.logger, otel.setup.meter, executionId => spanManager.getSqlContext(executionId))

    spanManager.startSqlSpan(qe.id, "SELECT * FROM range(1)", "Range")
    spanManager.endSqlSpan(qe.id, None)

    val listener = new OtelQueryExecutionListener(defaultConf)
    listener.onSuccess("collect", qe, 5_000_000L)

    val sqlSpan = otel.spanExporter.getFinishedSpanItems.asScala.find(_.getName == s"sql.query ${qe.id}").get
    val log = awaitLogs(1).head

    log.getSpanContext.getTraceId shouldBe sqlSpan.getTraceId
    log.getSpanContext.getSpanId shouldBe sqlSpan.getSpanId
    log.getAttributes.get(AttributeKey.longKey("spark.sql.execution.id")) shouldBe qe.id

    OtelHolder.set(otel.setup.logger, otel.setup.meter)
  }

  test("onSuccess falls back to active driver trace context when SQL span context is unavailable") {
    otel.reset()
    val listener = new OtelQueryExecutionListener(defaultConf)
    val qe = getQueryExecution
    val traceId = "093e935601d644d08cbe97f559425738"
    val spanId = "1c50f9d5ae324078"
    val traceparent = s"00-$traceId-$spanId-01"

    spark.sparkContext.setLocalProperty("spark.job.tags", s"traceparent:$traceparent")
    try {
      listener.onSuccess("collect", qe, 5_000_000L)
    } finally {
      spark.sparkContext.setLocalProperty("spark.job.tags", null)
    }

    val log = awaitLogs(1).head
    log.getSpanContext.getTraceId shouldBe traceId
    log.getSpanContext.getSpanId shouldBe spanId
    log.getAttributes.get(AttributeKey.longKey("spark.sql.execution.id")) shouldBe qe.id
  }

  test("onSuccess stamps Databricks run ids from active Spark local properties") {
    otel.reset()
    val listener = new OtelQueryExecutionListener(defaultConf)
    val qe = getQueryExecution

    spark.sparkContext.setLocalProperty("databricks.job.run.id", "parent-run-123")
    spark.sparkContext.setLocalProperty("databricks.job.run.task.id", "task-run-456")
    try {
      listener.onSuccess("collect", qe, 5_000_000L)
    } finally {
      spark.sparkContext.setLocalProperty("databricks.job.run.id", null)
      spark.sparkContext.setLocalProperty("databricks.job.run.task.id", null)
    }

    val log = awaitLogs(1).head
    val attrs = log.getAttributes
    attrs.get(AttributeKey.stringKey("databricks.job.run.id")) shouldBe "parent-run-123"
    attrs.get(AttributeKey.stringKey("databricks.job.run.task.id")) shouldBe "task-run-456"
  }

  test("onSuccess waits briefly for late SQL span context before emitting") {
    otel.reset()
    val qe = getQueryExecution
    val listener = new OtelQueryExecutionListener(defaultConf)
    val delayedSpan = otel.setup.tracer.spanBuilder("delayed-sql-context").startSpan()
    val delayedContext = Context.root().`with`(delayedSpan)
    val contextRef = new AtomicReference[Option[Context]](None)

    OtelHolder.set(otel.setup.logger, otel.setup.meter, executionId => if (executionId == qe.id) contextRef.get() else None)
    listener.onSuccess("collect", qe, 5_000_000L)

    contextRef.set(Some(delayedContext))

    eventually {
      val logs = awaitLogs(1)
      logs.head.getSpanContext.getTraceId shouldBe delayedSpan.getSpanContext.getTraceId
      logs.head.getSpanContext.getSpanId shouldBe delayedSpan.getSpanContext.getSpanId
    }

    delayedSpan.end()
    OtelHolder.set(otel.setup.logger, otel.setup.meter)
  }

  test("onFailure emits ERROR log with exception details") {
    otel.reset()
    val listener = new OtelQueryExecutionListener(defaultConf)
    val qe = getQueryExecution
    val exception = new RuntimeException("column 'x' not found")

    listener.onFailure("collect", qe, exception)

    val logs = awaitLogs(1)

    val log = logs.head
    log.getSeverity shouldBe Severity.ERROR
    log.getSeverityText shouldBe "ERROR"

    val attrs = log.getAttributes
    attrs.get(AttributeKey.stringKey("event.name")) shouldBe "sql.query.failure"
    attrs.get(AttributeKey.stringKey("spark.sql.action")) shouldBe "collect"
    attrs.get(AttributeKey.stringKey("spark.sql.error")) shouldBe "column 'x' not found"

    log.getBodyValue.asString() should include("RuntimeException")
    log.getBodyValue.asString() should include("column 'x' not found")
  }

  test("onFailure emits ERROR log but no success log") {
    otel.reset()
    val listener = new OtelQueryExecutionListener(defaultConf)
    val qe = getQueryExecution

    listener.onFailure("failAction", qe, new RuntimeException("fail"))

    val logs = awaitLogs(1)
    logs.head.getSeverity shouldBe Severity.ERROR
  }

  test("logsEnabled=false suppresses log emission") {
    otel.reset()
    val conf = new SparkConf()
      .set("spark.otel.logs.enabled", "false")
    val listener = new OtelQueryExecutionListener(conf)
    val qe = getQueryExecution

    listener.onSuccess("count", qe, 1_000_000L)

    otel.logExporter.getFinishedLogRecordItems.asScala shouldBe empty
  }

  test("logsEnabled=true still emits logs") {
    otel.reset()
    val conf = new SparkConf()
      .set("spark.otel.logs.enabled", "true")
    val listener = new OtelQueryExecutionListener(conf)
    val qe = getQueryExecution

    listener.onSuccess("noMetrics", qe, 1_000_000L)

    awaitLogs(1)
  }

  test("events before OtelHolder is set are silently dropped") {
    otel.reset()
    OtelHolder.clear()
    val listener = new OtelQueryExecutionListener(defaultConf)
    val qe = getQueryExecution

    listener.onSuccess("collect", qe, 1_000_000L)
    listener.onFailure("collect", qe, new RuntimeException("fail"))

    otel.logExporter.getFinishedLogRecordItems.asScala shouldBe empty

    // Restore for other tests
    OtelHolder.set(otel.setup.logger, otel.setup.meter)
  }

  test("long error messages are truncated") {
    otel.reset()
    val listener = new OtelQueryExecutionListener(defaultConf)
    val qe = getQueryExecution
    val longMsg = "x" * 2000
    val exception = new RuntimeException(longMsg)

    listener.onFailure("collect", qe, exception)

    val logs = awaitLogs(1)

    val errorAttr = logs.head.getAttributes.get(AttributeKey.stringKey("spark.sql.error"))
    errorAttr.length shouldBe (1024 + 3) // truncated + "..."
    errorAttr should endWith("...")
  }

  test("observed metric values preserve numeric precision") {
    val attrs = Attributes.builder()

    OtelQueryExecutionListener.putObservedMetricValue(attrs, "spark.sql.observed.count_int", Int.box(7))
    OtelQueryExecutionListener.putObservedMetricValue(attrs, "spark.sql.observed.count_double", Double.box(7.125))
    OtelQueryExecutionListener.putObservedMetricValue(
      attrs,
      "spark.sql.observed.count_decimal",
      new java.math.BigDecimal("1234567890.123456789")
    )

    val built = attrs.build()
    built.get(AttributeKey.longKey("spark.sql.observed.count_int")) shouldBe 7L
    built.get(AttributeKey.doubleKey("spark.sql.observed.count_double")).doubleValue() shouldBe 7.125 +- 0.000001
    built.get(AttributeKey.stringKey("spark.sql.observed.count_decimal")) shouldBe "1234567890.123456789"
  }
}
