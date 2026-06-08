package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.testutil.InMemoryOtel
import com.databrickslabs.otel.spark.trace.SpanManager
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

class SpanManagerSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private var otel: InMemoryOtel = _
  private var spanManager: SpanManager = _

  override def beforeEach(): Unit = {
    otel = new InMemoryOtel
    spanManager = new SpanManager(otel.setup.tracer)
  }

  test("SQL → Job → Stage creates proper parent-child hierarchy") {
    // Start SQL span
    spanManager.startSqlSpan(1L, "SELECT * FROM t", "PhysicalPlan")

    // Start job as child of SQL
    spanManager.startJobSpan(0, Some(1L), Seq(0))

    // Start stage as child of job
    spanManager.startStageSpan(0, 0, "Stage 0", 10)

    // End in reverse order
    spanManager.endStageSpan(0, 0, succeeded = true, None)
    spanManager.endJobSpan(0, succeeded = true)
    spanManager.endSqlSpan(1L, None)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 3

    val stageSpan = spans.find(_.getName == "spark.stage 0.0").get
    val jobSpan = spans.find(_.getName == "spark.job 0").get
    val sqlSpan = spans.find(_.getName == "sql.query 1").get

    // Stage's parent should be the job
    stageSpan.getParentSpanId shouldBe jobSpan.getSpanId

    // Job's parent should be the SQL span
    jobSpan.getParentSpanId shouldBe sqlSpan.getSpanId

    // SQL span should be a root (no parent)
    sqlSpan.getParentSpanId should (equal("0000000000000000") or have length 0)
  }

  test("Job without SQL context creates standalone root span") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.startStageSpan(0, 0, "Stage 0", 5)
    spanManager.endStageSpan(0, 0, succeeded = true, None)
    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 2

    val jobSpan = spans.find(_.getName == "spark.job 0").get
    val stageSpan = spans.find(_.getName == "spark.stage 0.0").get

    // Job should be root
    jobSpan.getParentSpanId should (equal("0000000000000000") or have length 0)

    // Stage should be child of job
    stageSpan.getParentSpanId shouldBe jobSpan.getSpanId
  }

  test("Stage retries create separate spans") {
    spanManager.startJobSpan(0, None, Seq(0))

    // First attempt
    spanManager.startStageSpan(0, 0, "Stage 0", 10)
    spanManager.endStageSpan(0, 0, succeeded = false, Some("OOM"))

    // Retry (attempt 1)
    spanManager.startStageSpan(0, 1, "Stage 0", 10)
    spanManager.endStageSpan(0, 1, succeeded = true, None)

    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 3

    val attempt0 = spans.find(_.getName == "spark.stage 0.0").get
    val attempt1 = spans.find(_.getName == "spark.stage 0.1").get

    attempt0.getStatus.getStatusCode.name() shouldBe "ERROR"
    attempt1.getStatus.getStatusCode.name() shouldBe "OK"
  }

  test("SQL span with error sets ERROR status") {
    spanManager.startSqlSpan(1L, "bad query", "plan")
    spanManager.endSqlSpan(1L, Some("Division by zero"))

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 1

    val sqlSpan = spans.head
    sqlSpan.getStatus.getStatusCode.name() shouldBe "ERROR"
    sqlSpan.getStatus.getDescription shouldBe "Division by zero"
  }

  test("SQL span omits raw description and physical plan attributes") {
    val longDescription = "d" * 5000
    val longPlan = "p" * 20000
    spanManager.startSqlSpan(1L, longDescription, longPlan)
    spanManager.endSqlSpan(1L, None)

    val sqlSpan = otel.spanExporter.getFinishedSpanItems.asScala.head
    val desc = sqlSpan.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.sql.description"))
    val plan = sqlSpan.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.sql.physical_plan"))
    desc shouldBe null
    plan shouldBe null
  }

  test("getStageContext returns context while stage is active") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.startStageSpan(0, 0, "Stage 0", 10)

    spanManager.getStageContext(0, 0) shouldBe defined

    spanManager.endStageSpan(0, 0, succeeded = true, None)

    spanManager.getStageContext(0, 0) shouldBe None
  }

  test("getSqlContext returns context for recently completed SQL spans") {
    spanManager.startSqlSpan(7L, "SELECT 7", "Project")
    spanManager.endSqlSpan(7L, None)

    spanManager.getSqlContext(7L) shouldBe defined
  }

  // --- Remote trace context propagation ---

  test("SQL span with traceparent in jobTags gets remote parent") {
    val traceId = "0af7651916cd43dd8448eb211c80319c"
    val spanId = "b7ad6b7169203331"
    val tags = Set(s"SparkConnect_SessionTag_User_X_Session_Y_Tag_traceparent:00-$traceId-$spanId-01")

    spanManager.startSqlSpan(1L, "SELECT 1", "plan", jobTags = tags)
    spanManager.endSqlSpan(1L, None)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 1

    val sqlSpan = spans.head
    sqlSpan.getTraceId shouldBe traceId
    sqlSpan.getParentSpanId shouldBe spanId
  }

  test("SQL span with raw traceparent tag (classic addTag) gets remote parent") {
    val traceId = "abcdef1234567890abcdef1234567890"
    val spanId = "1234567890abcdef"
    // Classic SparkSession wraps differently but still contains traceparent:
    val tags = Set(s"session_uuid_thread_uuid_traceparent:00-$traceId-$spanId-01")

    spanManager.startSqlSpan(1L, "SELECT 1", "plan", jobTags = tags)
    spanManager.endSqlSpan(1L, None)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val sqlSpan = spans.head
    sqlSpan.getTraceId shouldBe traceId
    sqlSpan.getParentSpanId shouldBe spanId
  }

  test("Job without SQL parent uses traceparent from properties") {
    val traceId = "11111111111111111111111111111111"
    val spanId = "2222222222222222"
    val props = new java.util.Properties()
    props.setProperty("traceparent", s"00-$traceId-$spanId-01")

    spanManager.startJobSpan(0, None, Seq(0), jobProperties = props)
    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val jobSpan = spans.head
    jobSpan.getTraceId shouldBe traceId
    jobSpan.getParentSpanId shouldBe spanId
  }

  test("Job with SQL parent and late traceparent re-binds SQL span under remote parent") {
    // Simulates Connect/Databricks: SQL span created without traceparent (jobTags empty),
    // but the job properties contain the traceparent from spark.addTag().
    val plan = """== Physical Plan ==
PhotonProject

== Photon Explanation ==
Photon does not fully support the query because:

	array_insert(array(cast(id#37L as string)), -1, new_element, false) is not supported:
		The expression `array_insert` with input expressions `(array, literal, literal)` is currently unimplemented.
"""
    spanManager.startSqlSpan(1L, "SELECT 1", plan)

    val remoteTraceId = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    val remoteSpanId = "bbbbbbbbbbbbbbbb"
    val props = new java.util.Properties()
    props.setProperty("traceparent", s"00-$remoteTraceId-$remoteSpanId-01")

    spanManager.startJobSpan(0, Some(1L), Seq(0), jobProperties = props)
    spanManager.endJobSpan(0, succeeded = true)
    spanManager.endSqlSpan(1L, None)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans.count(_.getName == "sql.query 1") shouldBe 1

    val sqlSpan = spans.find(_.getName == "sql.query 1").get

    val jobSpan = spans.find(_.getName == "spark.job 0").get
    sqlSpan.getTraceId shouldBe remoteTraceId
    sqlSpan.getParentSpanId shouldBe remoteSpanId
    sqlSpan.getStartEpochNanos should be < jobSpan.getStartEpochNanos
    sqlSpan.getAttributes.get(io.opentelemetry.api.common.AttributeKey.booleanKey("spark.sql.photon.enabled")) shouldBe true
    sqlSpan.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringArrayKey("spark.sql.photon.fallback_reasons")) should not be null
    sqlSpan.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringArrayKey("spark.sql.photon.fallback_expressions")) should not be null

    // Job should be child of the late-bound SQL span
    jobSpan.getParentSpanId shouldBe sqlSpan.getSpanId
    jobSpan.getTraceId shouldBe remoteTraceId
  }

  test("Job with SQL parent that already has remote parent does not rebind") {
    // SQL span already has a traceparent from jobTags — job properties should not cause rebind
    val traceId = "cccccccccccccccccccccccccccccccc"
    val spanId = "dddddddddddddddd"
    val tags = Set(s"traceparent:00-$traceId-$spanId-01")

    spanManager.startSqlSpan(1L, "SELECT 1", "plan", jobTags = tags)

    val props = new java.util.Properties()
    props.setProperty("traceparent", s"00-$traceId-$spanId-01")

    spanManager.startJobSpan(0, Some(1L), Seq(0), jobProperties = props)
    spanManager.endJobSpan(0, succeeded = true)
    spanManager.endSqlSpan(1L, None)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val sqlSpan = spans.find(s => s.getName == "sql.query 1" && s.getTraceId == traceId).get
    val jobSpan = spans.find(_.getName == "spark.job 0").get

    // Job should be child of SQL span, both in the remote trace
    jobSpan.getParentSpanId shouldBe sqlSpan.getSpanId
    jobSpan.getTraceId shouldBe traceId
    sqlSpan.getParentSpanId shouldBe spanId
  }

  test("Job uses traceparent from spark.job.tags property") {
    val traceId = "33333333333333333333333333333333"
    val spanId = "4444444444444444"
    val props = new java.util.Properties()
    props.setProperty("spark.job.tags", s"some_other_tag,wrapped_prefix_traceparent:00-$traceId-$spanId-01")

    spanManager.startJobSpan(0, None, Seq(0), jobProperties = props)
    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val jobSpan = spans.head
    jobSpan.getTraceId shouldBe traceId
    jobSpan.getParentSpanId shouldBe spanId
  }

  test("SQL and JVM descendant spans inherit Databricks run ids from Python tags and properties") {
    val tags = Set(
      "traceparent:00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
      "databricks.job.run.id:parent-run-123",
      "databricks.job.run.task.id:task-run-456"
    )
    val props = new java.util.Properties()
    props.setProperty("traceparent", "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01")
    props.setProperty("databricks.job.run.id", "parent-run-123")
    props.setProperty("databricks.job.run.task.id", "task-run-456")

    spanManager.startSqlSpan(1L, "SELECT 1", "plan", jobTags = tags)
    spanManager.startJobSpan(0, Some(1L), Seq(7), jobProperties = props)
    spanManager.startStageSpan(7, 0, "Stage 7", 2)
    spanManager.endStageSpan(7, 0, succeeded = true, None)
    spanManager.endJobSpan(0, succeeded = true)
    spanManager.endSqlSpan(1L, None)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val sqlSpan = spans.find(_.getName == "sql.query 1").get
    val jobSpan = spans.find(_.getName == "spark.job 0").get
    val stageSpan = spans.find(_.getName == "spark.stage 7.0").get
    val jobRunKey = io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.run.id")
    val taskRunKey = io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.run.task.id")

    Seq(sqlSpan, jobSpan, stageSpan).foreach { span =>
      span.getAttributes.get(jobRunKey) shouldBe "parent-run-123"
      span.getAttributes.get(taskRunKey) shouldBe "task-run-456"
    }
  }

  test("invalid traceparent is ignored gracefully") {
    val tags = Set("traceparent:not-valid-at-all")
    spanManager.startSqlSpan(1L, "SELECT 1", "plan", jobTags = tags)
    spanManager.endSqlSpan(1L, None)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val sqlSpan = spans.head
    // Should be a root span (no parent)
    sqlSpan.getParentSpanId should (equal("0000000000000000") or have length 0)
  }

  test("stage span records operators as string array attribute") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.startStageSpan(0, 0, "Stage 0", 10, operators = Seq("WholeStageCodegen (1)", "Sort", "Exchange", "Scan parquet"))
    spanManager.endStageSpan(0, 0, succeeded = true, None)
    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val stageSpan = spans.find(_.getName == "spark.stage 0.0").get
    val key = io.opentelemetry.api.common.AttributeKey.stringArrayKey("spark.stage.operators")
    val operators = stageSpan.getAttributes.get(key)
    operators should not be null
    operators.asScala shouldBe Seq("WholeStageCodegen (1)", "Sort", "Exchange", "Scan parquet")
  }

  // --- Span links ---

  test("stage retry adds link to previous attempt") {
    spanManager.startJobSpan(0, None, Seq(0))

    // Attempt 0 — fails
    spanManager.startStageSpan(0, 0, "Stage 0", 10)
    spanManager.endStageSpan(0, 0, succeeded = false, Some("OOM"))

    // Attempt 1 — retry, should link to attempt 0
    spanManager.startStageSpan(0, 1, "Stage 0", 10)
    spanManager.endStageSpan(0, 1, succeeded = true, None)

    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val attempt0 = spans.find(_.getName == "spark.stage 0.0").get
    val attempt1 = spans.find(_.getName == "spark.stage 0.1").get

    val links = attempt1.getLinks.asScala
    links should have size 1

    val link = links.head
    link.getSpanContext.getSpanId shouldBe attempt0.getSpanId
    link.getSpanContext.getTraceId shouldBe attempt0.getTraceId
    link.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.link.type")) shouldBe "retry"
    link.getAttributes.get(io.opentelemetry.api.common.AttributeKey.longKey("spark.stage.previous_attempt")) shouldBe 0L
  }

  test("stage retry chain links each attempt to its predecessor") {
    spanManager.startJobSpan(0, None, Seq(0))

    // 3 attempts: 0 → 1 → 2
    spanManager.startStageSpan(0, 0, "Stage 0", 10)
    spanManager.endStageSpan(0, 0, succeeded = false, Some("OOM"))

    spanManager.startStageSpan(0, 1, "Stage 0", 10)
    spanManager.endStageSpan(0, 1, succeeded = false, Some("Fetch failed"))

    spanManager.startStageSpan(0, 2, "Stage 0", 10)
    spanManager.endStageSpan(0, 2, succeeded = true, None)

    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val attempt0 = spans.find(_.getName == "spark.stage 0.0").get
    val attempt1 = spans.find(_.getName == "spark.stage 0.1").get
    val attempt2 = spans.find(_.getName == "spark.stage 0.2").get

    // Attempt 0 has no links
    attempt0.getLinks.asScala shouldBe empty

    // Attempt 1 links to attempt 0
    attempt1.getLinks.asScala should have size 1
    attempt1.getLinks.asScala.head.getSpanContext.getSpanId shouldBe attempt0.getSpanId

    // Attempt 2 links to attempt 1
    attempt2.getLinks.asScala should have size 1
    attempt2.getLinks.asScala.head.getSpanContext.getSpanId shouldBe attempt1.getSpanId
  }

  test("stage shuffle dependency adds links to parent stages") {
    spanManager.startJobSpan(0, None, Seq(0, 1, 2))

    // Stage 0 — no parents (leaf scan)
    spanManager.startStageSpan(0, 0, "Stage 0", 10)
    spanManager.endStageSpan(0, 0, succeeded = true, None)

    // Stage 1 — no parents (another leaf scan)
    spanManager.startStageSpan(1, 0, "Stage 1", 10)
    spanManager.endStageSpan(1, 0, succeeded = true, None)

    // Stage 2 — depends on stages 0 and 1 (shuffle join)
    spanManager.startStageSpan(2, 0, "Stage 2", 20, parentStageIds = Seq(0, 1))
    spanManager.endStageSpan(2, 0, succeeded = true, None)

    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val stage0 = spans.find(_.getName == "spark.stage 0.0").get
    val stage1 = spans.find(_.getName == "spark.stage 1.0").get
    val stage2 = spans.find(_.getName == "spark.stage 2.0").get

    // Stages 0 and 1 have no links
    stage0.getLinks.asScala shouldBe empty
    stage1.getLinks.asScala shouldBe empty

    // Stage 2 links to both parents
    val links = stage2.getLinks.asScala
    links should have size 2

    val linkSpanIds = links.map(_.getSpanContext.getSpanId).toSet
    linkSpanIds should contain(stage0.getSpanId)
    linkSpanIds should contain(stage1.getSpanId)

    links.foreach { link =>
      link.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.link.type")) shouldBe "shuffle_dependency"
    }
  }

  test("stage dependency links use latest attempt of parent stage") {
    spanManager.startJobSpan(0, None, Seq(0, 1))

    // Stage 0 attempt 0 — fails
    spanManager.startStageSpan(0, 0, "Stage 0", 10)
    spanManager.endStageSpan(0, 0, succeeded = false, Some("OOM"))

    // Stage 0 attempt 1 — succeeds
    spanManager.startStageSpan(0, 1, "Stage 0", 10)
    spanManager.endStageSpan(0, 1, succeeded = true, None)

    // Stage 1 depends on stage 0 — should link to attempt 1 (the success)
    spanManager.startStageSpan(1, 0, "Stage 1", 10, parentStageIds = Seq(0))
    spanManager.endStageSpan(1, 0, succeeded = true, None)

    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val stage0attempt1 = spans.find(_.getName == "spark.stage 0.1").get
    val stage1 = spans.find(_.getName == "spark.stage 1.0").get

    val links = stage1.getLinks.asScala
    links should have size 1
    links.head.getSpanContext.getSpanId shouldBe stage0attempt1.getSpanId
  }

  test("stage with both retry and dependency links") {
    spanManager.startJobSpan(0, None, Seq(0, 1))

    // Stage 0 completes
    spanManager.startStageSpan(0, 0, "Stage 0", 10)
    spanManager.endStageSpan(0, 0, succeeded = true, None)

    // Stage 1 attempt 0 — fails (depends on stage 0)
    spanManager.startStageSpan(1, 0, "Stage 1", 10, parentStageIds = Seq(0))
    spanManager.endStageSpan(1, 0, succeeded = false, Some("Fetch failed"))

    // Stage 1 attempt 1 — retry, still depends on stage 0
    spanManager.startStageSpan(1, 1, "Stage 1", 10, parentStageIds = Seq(0))
    spanManager.endStageSpan(1, 1, succeeded = true, None)

    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val stage0 = spans.find(_.getName == "spark.stage 0.0").get
    val stage1a0 = spans.find(_.getName == "spark.stage 1.0").get
    val stage1a1 = spans.find(_.getName == "spark.stage 1.1").get

    // Stage 1 attempt 0: 1 link (dependency on stage 0)
    val links0 = stage1a0.getLinks.asScala
    links0 should have size 1
    links0.head.getSpanContext.getSpanId shouldBe stage0.getSpanId

    // Stage 1 attempt 1: 2 links (retry of attempt 0 + dependency on stage 0)
    val links1 = stage1a1.getLinks.asScala
    links1 should have size 2

    val retryLink = links1.find(_.getAttributes.get(
      io.opentelemetry.api.common.AttributeKey.stringKey("spark.link.type")) == "retry").get
    retryLink.getSpanContext.getSpanId shouldBe stage1a0.getSpanId

    val depLink = links1.find(_.getAttributes.get(
      io.opentelemetry.api.common.AttributeKey.stringKey("spark.link.type")) == "shuffle_dependency").get
    depLink.getSpanContext.getSpanId shouldBe stage0.getSpanId
  }

  test("stage span with empty operators omits attribute") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.startStageSpan(0, 0, "Stage 0", 10, operators = Seq.empty)
    spanManager.endStageSpan(0, 0, succeeded = true, None)
    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val stageSpan = spans.find(_.getName == "spark.stage 0.0").get
    val key = io.opentelemetry.api.common.AttributeKey.stringArrayKey("spark.stage.operators")
    stageSpan.getAttributes.get(key) shouldBe null
  }

  test("cleanupStage retains completed stage contexts for shuffle dependency links") {
    spanManager.startJobSpan(0, None, Seq(0, 1))

    // Complete stage 0, then clean it up as StageSpanHandler does.
    spanManager.startStageSpan(0, 0, "Stage 0", 5)
    spanManager.endStageSpan(0, 0, succeeded = true, None)
    spanManager.cleanupStage(0, 0)

    // Stage 1 depends on stage 0; shuffle dependency link should be present
    // because completed stage contexts are retained (bounded by eviction).
    spanManager.startStageSpan(1, 0, "Stage 1", 5, parentStageIds = Seq(0))
    spanManager.endStageSpan(1, 0, succeeded = true, None)
    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val stage1 = spans.find(_.getName == "spark.stage 1.0").get
    stage1.getLinks.asScala should have size 1
    val link = stage1.getLinks.asScala.head
    link.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.link.type")) shouldBe "shuffle_dependency"
  }

  test("empty jobTags produces no remote parent") {
    spanManager.startSqlSpan(1L, "SELECT 1", "plan", jobTags = Set.empty)
    spanManager.endSqlSpan(1L, None)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    val sqlSpan = spans.head
    sqlSpan.getParentSpanId should (equal("0000000000000000") or have length 0)
  }

  // --- STATUS_CODE_OK on success ---

  test("successful SQL span sets OK status") {
    spanManager.startSqlSpan(1L, "SELECT 1", "plan")
    spanManager.endSqlSpan(1L, None)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans.head.getStatus.getStatusCode.name() shouldBe "OK"
  }

  test("successful job span sets OK status") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.endJobSpan(0, succeeded = true)

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans.head.getStatus.getStatusCode.name() shouldBe "OK"
  }

  test("successful stage span sets OK status") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.startStageSpan(0, 0, "Stage 0", 10)
    spanManager.endStageSpan(0, 0, succeeded = true, None)
    spanManager.endJobSpan(0, succeeded = true)

    val stageSpan = otel.spanExporter.getFinishedSpanItems.asScala.find(_.getName == "spark.stage 0.0").get
    stageSpan.getStatus.getStatusCode.name() shouldBe "OK"
  }

  // --- job result status ---

  test("job span omits result attribute on success") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.endJobSpan(0, succeeded = true, result = "succeeded")

    val jobSpan = otel.spanExporter.getFinishedSpanItems.asScala.head
    val resultAttr = jobSpan.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.job.result"))
    resultAttr shouldBe null
    jobSpan.getStatus.getStatusCode.name() shouldBe "OK"
  }

  test("job span omits result attribute on failure") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.endJobSpan(0, succeeded = false, result = "failed: OOM killer")

    val jobSpan = otel.spanExporter.getFinishedSpanItems.asScala.head
    val resultAttr = jobSpan.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.job.result"))
    resultAttr shouldBe null
    jobSpan.getStatus.getStatusCode.name() shouldBe "ERROR"
  }

  test("job span omits result attribute when empty") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.endJobSpan(0, succeeded = true)

    val jobSpan = otel.spanExporter.getFinishedSpanItems.asScala.head
    val resultAttr = jobSpan.getAttributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("spark.job.result"))
    resultAttr shouldBe null
  }

  // --- Stage accumulables (spill/shuffle) ---

  test("stage span records accumulable attributes") {
    spanManager.startJobSpan(0, None, Seq(0))
    spanManager.startStageSpan(0, 0, "Stage 0", 10)

    val accumulables = Map(
      "spark.stage.spill.disk.bytes" -> 1048576L,
      "spark.stage.spill.memory.bytes" -> 2097152L,
      "spark.stage.shuffle.write.bytes" -> 4194304L,
      "spark.stage.shuffle.read.bytes" -> 8388608L,
      "spark.stage.shuffle.read.local.bytes" -> 3145728L,
      "spark.stage.shuffle.read.remote.bytes" -> 5242880L,
      "spark.stage.input.bytes" -> 16777216L,
      "spark.stage.output.bytes" -> 33554432L
    )
    spanManager.endStageSpan(0, 0, succeeded = true, None, accumulables = accumulables)
    spanManager.endJobSpan(0, succeeded = true)

    val stageSpan = otel.spanExporter.getFinishedSpanItems.asScala.find(_.getName == "spark.stage 0.0").get
    val longKey = io.opentelemetry.api.common.AttributeKey.longKey(_: String)
    stageSpan.getAttributes.get(longKey("spark.stage.spill.disk.bytes")) shouldBe 1048576L
    stageSpan.getAttributes.get(longKey("spark.stage.spill.memory.bytes")) shouldBe 2097152L
    stageSpan.getAttributes.get(longKey("spark.stage.shuffle.write.bytes")) shouldBe 4194304L
    stageSpan.getAttributes.get(longKey("spark.stage.shuffle.read.bytes")) shouldBe 8388608L
    stageSpan.getAttributes.get(longKey("spark.stage.shuffle.read.local.bytes")) shouldBe 3145728L
    stageSpan.getAttributes.get(longKey("spark.stage.shuffle.read.remote.bytes")) shouldBe 5242880L
    stageSpan.getAttributes.get(longKey("spark.stage.input.bytes")) shouldBe 16777216L
    stageSpan.getAttributes.get(longKey("spark.stage.output.bytes")) shouldBe 33554432L
  }

  // --- Photon Explanation parsing ---

  test("Photon fully supported query sets fully_supported=true with no fallback") {
    val plan = """== Physical Plan ==
* ColumnarToRow (5)
+- PhotonResultStage (4)
   +- PhotonProject (3)
      +- PhotonFilter (2)
         +- PhotonRange (1)


== Photon Explanation ==
The query is fully supported by Photon.
"""
    spanManager.startSqlSpan(1L, "SELECT id FROM t", plan)
    spanManager.endSqlSpan(1L, None)

    val sqlSpan = otel.spanExporter.getFinishedSpanItems.asScala.head
    val boolKey = io.opentelemetry.api.common.AttributeKey.booleanKey(_: String)
    val strArrKey = io.opentelemetry.api.common.AttributeKey.stringArrayKey(_: String)

    sqlSpan.getAttributes.get(boolKey("spark.sql.photon.enabled")) shouldBe true
    sqlSpan.getAttributes.get(boolKey("spark.sql.photon.fully_supported")) shouldBe true
    sqlSpan.getAttributes.get(strArrKey("spark.sql.photon.fallback_reasons")) shouldBe null
    sqlSpan.getAttributes.get(strArrKey("spark.sql.photon.fallback_expressions")) shouldBe null
  }

  test("Photon fallback extracts expression names and reasons from plan") {
    // Real plan from our test run: array_append (rewritten to array_insert)
    val plan = """== Physical Plan ==
* Project (5)
+- * ColumnarToRow (4)
   +- PhotonResultStage (3)
      +- PhotonFilter (2)
         +- PhotonRange (1)

(5) Project [codegen id : 1]
Output [2]: [id#37L, array_insert(array(cast(id#37L as string)), -1, new_element, false) AS appended#29]

== Photon Explanation ==
Photon does not fully support the query because:

	array_insert(array(cast(id#37L as string)), -1, new_element, false) is not supported:
		The expression `array_insert` with input expressions `(array, literal, literal)` is currently unimplemented. If possible, try to rewrite with other expressions.

Reference node:
	Project [id#37L, array_insert(array(cast(id#37L as string)), -1, new_element, false) AS appended#29]
"""
    spanManager.startSqlSpan(2L, "SELECT array_append(...)", plan)
    spanManager.endSqlSpan(2L, None)

    val sqlSpan = otel.spanExporter.getFinishedSpanItems.asScala.find(_.getName == "sql.query 2").get
    val boolKey = io.opentelemetry.api.common.AttributeKey.booleanKey(_: String)
    val strArrKey = io.opentelemetry.api.common.AttributeKey.stringArrayKey(_: String)

    sqlSpan.getAttributes.get(boolKey("spark.sql.photon.enabled")) shouldBe true
    sqlSpan.getAttributes.get(boolKey("spark.sql.photon.fully_supported")) shouldBe false

    val reasons = sqlSpan.getAttributes.get(strArrKey("spark.sql.photon.fallback_reasons")).asScala
    reasons should have size 1
    reasons.head should include("array_insert")
    reasons.head should include("is not supported")

    val expressions = sqlSpan.getAttributes.get(strArrKey("spark.sql.photon.fallback_expressions")).asScala
    expressions should contain("array_insert")
  }

  test("Photon fallback with multiple unsupported expressions") {
    val plan = """== Physical Plan ==
* Project (3)
+- PhotonFilter (2)
   +- PhotonRange (1)

== Photon Explanation ==
Photon does not fully support the query because:

	array_insert(str_arr, -1, x, false) is not supported:
		The expression `array_insert` with input expressions `(attributereference, literal, literal)` is currently unimplemented. If possible, try to rewrite with other expressions.

	map_from_arrays(keys, vals) is not supported:
		The expression `map_from_arrays` with input expressions `(attributereference, attributereference)` is currently unimplemented. If possible, try to rewrite with other expressions.
"""
    spanManager.startSqlSpan(3L, "SELECT ...", plan)
    spanManager.endSqlSpan(3L, None)

    val sqlSpan = otel.spanExporter.getFinishedSpanItems.asScala.find(_.getName == "sql.query 3").get
    val strArrKey = io.opentelemetry.api.common.AttributeKey.stringArrayKey(_: String)

    val reasons = sqlSpan.getAttributes.get(strArrKey("spark.sql.photon.fallback_reasons")).asScala
    reasons should have size 2

    val expressions = sqlSpan.getAttributes.get(strArrKey("spark.sql.photon.fallback_expressions")).asScala
    expressions should contain allOf("array_insert", "map_from_arrays")
  }

  // --- drainOrphanedSpans (shutdown flush) ---

  test("drainOrphanedSpans force-ends all in-flight spans with orphaned attribute") {
    // Build a full SQL → Job → Stage hierarchy, but never call end*
    spanManager.startSqlSpan(1L, "SELECT * FROM t", "plan")
    spanManager.startJobSpan(0, Some(1L), Seq(0))
    spanManager.startStageSpan(0, 0, "Stage 0", 10)

    // Nothing exported yet
    otel.spanExporter.getFinishedSpanItems shouldBe empty

    val drained = spanManager.drainOrphanedSpans()
    drained shouldBe 3

    val spans = otel.spanExporter.getFinishedSpanItems.asScala
    spans should have size 3

    val boolKey = io.opentelemetry.api.common.AttributeKey.booleanKey("spark.span.orphaned")
    spans.foreach { span =>
      span.getAttributes.get(boolKey) shouldBe true
      span.getStatus.getStatusCode.name() shouldBe "ERROR"
      span.getStatus.getDescription shouldBe "Span orphaned at application shutdown"
    }
  }

  test("drainOrphanedSpans returns 0 when no spans are in-flight") {
    // Start and properly end everything
    spanManager.startSqlSpan(1L, "SELECT 1", "plan")
    spanManager.endSqlSpan(1L, None)

    val drained = spanManager.drainOrphanedSpans()
    drained shouldBe 0
  }

  test("drainOrphanedSpans only drains unclosed spans") {
    // SQL and job started, stage completed normally, job and SQL still open
    spanManager.startSqlSpan(1L, "SELECT * FROM t", "plan")
    spanManager.startJobSpan(0, Some(1L), Seq(0))
    spanManager.startStageSpan(0, 0, "Stage 0", 10)
    spanManager.endStageSpan(0, 0, succeeded = true, None)

    otel.spanExporter.getFinishedSpanItems.asScala should have size 1 // stage only

    val drained = spanManager.drainOrphanedSpans()
    drained shouldBe 2 // job + SQL

    val allSpans = otel.spanExporter.getFinishedSpanItems.asScala
    allSpans should have size 3

    val boolKey = io.opentelemetry.api.common.AttributeKey.booleanKey("spark.span.orphaned")
    val orphaned = allSpans.filter(s => s.getAttributes.get(boolKey) == true)
    orphaned should have size 2
    orphaned.map(_.getName).toSet shouldBe Set("spark.job 0", "sql.query 1")
  }

  test("non-Photon plan sets no photon attributes") {
    val plan = """== Physical Plan ==
WholeStageCodegen (2)
+- Filter (1)
   +- Scan parquet (0)
"""
    spanManager.startSqlSpan(4L, "SELECT * FROM t", plan)
    spanManager.endSqlSpan(4L, None)

    val sqlSpan = otel.spanExporter.getFinishedSpanItems.asScala.find(_.getName == "sql.query 4").get
    val boolKey = io.opentelemetry.api.common.AttributeKey.booleanKey(_: String)

    sqlSpan.getAttributes.get(boolKey("spark.sql.photon.enabled")) shouldBe null
    sqlSpan.getAttributes.get(boolKey("spark.sql.photon.fully_supported")) shouldBe null
  }
}
