package com.databrickslabs.otel.spark

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.spark.deploy.history.EventLogFileReader
import org.apache.spark.scheduler._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.{HttpURLConnection, URI, URLEncoder}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path => NioPath, Paths}
import java.util.concurrent.{ConcurrentHashMap, CopyOnWriteArrayList}
import scala.jdk.CollectionConverters._
import scala.util.Using

/**
 * Manual local OSS data-fidelity check against the real local OTLP stack.
 *
 * Run with:
 *   SPARK_OTEL_RUN_LOCAL_OTLP_SMOKE=1 OTEL_ENDPOINT=http://127.0.0.1:4318 sbt "testOnly com.databrickslabs.otel.spark.LocalOssOtlpFidelitySuite"
 */
class LocalOssOtlpFidelitySuite extends AnyFunSuite with Matchers {
  import LocalOssOtlpFidelitySuite._

  private val endpoint = sys.env.getOrElse("OTEL_ENDPOINT", "")
  private val serviceName = s"spark-otel-local-fidelity-${System.nanoTime()}"
  private lazy val result = lazyResult()

  test("Spark event log is parseable and complete", ManualOtlpTag) {
    result.truth.appName shouldBe serviceName
    result.truth.eventLogFiles should not be empty
    result.truth.eventLogFiles.exists(path => Files.size(path) > 0L) shouldBe true
    result.truth.jobIds should not be empty
    result.truth.stageKeys should not be empty
    result.truth.taskIds should not be empty
  }

  test("decoded OTLP spans match Spark event-log jobs, stages, tasks, and SQL executions", ManualOtlpTag) {
    val truth = result.truth
    val spans = result.signals.spans

    spans.flatMap(_.longAttr("spark.sql.execution.id")).toSet shouldBe truth.sqlExecutionIds
    spans.filter(_.name.startsWith("spark.job")).flatMap(_.longAttr("spark.job.id")).toSet shouldBe truth.jobIds
    spans.filter(_.name.startsWith("spark.stage")).map(_.stageKey).toSet shouldBe truth.stageKeys
    spans.filter(_.name.startsWith("spark.task")).flatMap(_.longAttr("spark.task.id")).toSet shouldBe truth.taskIds

    val bySpanId = spans.map(span => span.spanId -> span).toMap
    val sqlSpanByExecutionId = spans
      .filter(_.name.startsWith("sql.query"))
      .flatMap(span => span.longAttr("spark.sql.execution.id").map(_ -> span))
      .toMap
    val jobSpanByJobId = spans
      .filter(_.name.startsWith("spark.job"))
      .flatMap(span => span.longAttr("spark.job.id").map(_.toInt -> span))
      .toMap

    truth.jobToSqlExecutionId.foreach { case (jobId, executionId) =>
      val jobSpan = jobSpanByJobId(jobId)
      val sqlSpan = sqlSpanByExecutionId(executionId)
      jobSpan.parentSpanId shouldBe sqlSpan.spanId
      jobSpan.traceId shouldBe sqlSpan.traceId
    }

    truth.stageToJobId.foreach { case (stageKey, jobId) =>
      val stageSpan = spans.filter(_.name.startsWith("spark.stage")).find(_.stageKey == stageKey).get
      val jobSpan = jobSpanByJobId(jobId)
      stageSpan.parentSpanId shouldBe jobSpan.spanId
      stageSpan.traceId shouldBe jobSpan.traceId
      bySpanId should contain key stageSpan.parentSpanId
    }
  }

  test("decoded OTLP metrics match Spark event-log source values", ManualOtlpTag) {
    val truth = result.truth
    val metrics = result.signals.metrics

    metrics.sumMaxBy("spark.job.count", "spark.job.id") shouldBe truth.jobIds.map(_ -> 1L).toMap
    metrics.histogramMaxBy("spark.job.duration", "spark.job.id").mapValuesCompat(_.roundedSum) shouldBe
      truth.jobDurationMs.map { case (jobId, durationMs) => jobId.toLong -> durationMs }

    metrics.sumMaxBy("spark.stage.count", "spark.stage.id") shouldBe truth.stageIds.map(_ -> 1L).toMap
    metrics.sumMaxBy("spark.stage.tasks.completed", "spark.stage.id") shouldBe
      truth.stageTaskCounts.map { case ((stageId, _), count) => stageId.toLong -> count.toLong }
    metrics.histogramMaxBy("spark.stage.duration", "spark.stage.id").mapValuesCompat(_.roundedSum) shouldBe
      truth.stageDurationMs.map { case ((stageId, _), durationMs) => stageId.toLong -> durationMs }

    metrics.histogramMaxByStage("spark.task.duration").mapValuesCompat(_.count) shouldBe truth.stageTaskCounts
    metrics.histogramMaxByStage("spark.task.duration").mapValuesCompat(_.roundedSum) shouldBe truth.stageTaskDurationMs
    metrics.histogramMaxByStage("spark.task.jvm_gc_time").mapValuesCompat(_.count) shouldBe truth.stageTaskCounts
    metrics.histogramMaxByStage("spark.task.jvm_gc_time").mapValuesCompat(_.roundedSum) shouldBe truth.stageTaskGcMs
  }

  test("decoded OTLP logs match task records and natural driver/executor logs", ManualOtlpTag) {
    val truth = result.truth
    val logs = result.signals.logs

    logs.map(_.body) should contain(result.driverLogMarker)
    logs.map(_.body) should contain(result.executorLogMarker)

    result.naturalLogs should contain(result.driverLogMarker)
    result.naturalLogs should contain(result.executorLogMarker)

    val taskLogIds = logs.flatMap(_.longAttr("spark.task.id")).toSet
    taskLogIds shouldBe truth.taskIds

    logs.exists(_.stringAttr("event.name").contains("application.start")) shouldBe true
    logs.exists(_.stringAttr("event.name").contains("application.end")) shouldBe true
  }

  test("Victoria backends contain the same local OSS run", ManualOtlpTag) {
    result.victoria.metricsResponse should include("spark_job_duration")
    result.victoria.metricsResponse should include("spark_task_duration")
    result.victoria.logsResponse should include(result.driverLogMarker)
    result.victoria.logsResponse should include(result.executorLogMarker)
    result.victoria.traceServicesResponse should include(serviceName)
    result.victoria.traceOperationsResponse should include("sql.query")
    result.victoria.traceOperationsResponse should include("spark.job")
    result.victoria.traceOperationsResponse should include("spark.stage")
  }

  private def lazyResult(): FidelityResult = {
    assume(endpoint.nonEmpty, "Set OTEL_ENDPOINT to run the local OSS OTLP fidelity suite")
    runFidelity()
  }

  private def runFidelity(): FidelityResult = {
    val exportDir = localExportDir()
    val driverLogMarker = s"spark-otel-fidelity-driver-log-${System.nanoTime()}"
    val executorLogMarker = s"spark-otel-fidelity-executor-log-${System.nanoTime()}"
    val eventLogDir = Files.createTempDirectory("spark-otel-local-fidelity-event-log-")
    val captureAppender = new CapturingAppender(s"spark-otel-fidelity-natural-log-capture-${System.nanoTime()}")
    captureAppender.start()
    addCaptureAppender(captureAppender)

    try {
      runSparkWorkload(eventLogDir, driverLogMarker, executorLogMarker)
      val truth = replayEventLog(eventLogDir)
      val signals = waitForSignals(exportDir, truth, driverLogMarker, executorLogMarker)
      val victoria = waitForVictoria(serviceName, driverLogMarker, executorLogMarker)
      FidelityResult(
        truth = truth,
        signals = signals,
        victoria = victoria,
        naturalLogs = captureAppender.messages.asScala.toSeq,
        driverLogMarker = driverLogMarker,
        executorLogMarker = executorLogMarker)
    } finally {
      captureAppender.stop()
      removeCaptureAppender(captureAppender)
    }
  }

  private def runSparkWorkload(
      eventLogDir: NioPath,
      driverLogMarker: String,
      executorLogMarker: String): Unit = {
    val spark = SparkSession.builder()
      .master("local[2]")
      .appName(serviceName)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.adaptive.enabled", "false")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.eventLog.enabled", "true")
      .config("spark.eventLog.dir", eventLogDir.toUri.toString)
      .config("spark.extraListeners", "com.databrickslabs.otel.spark.OtelSparkListener")
      .config("spark.sql.queryExecutionListeners", "com.databrickslabs.otel.spark.OtelQueryExecutionListener")
      .config("spark.plugins", "com.databrickslabs.otel.spark.OtelLogPlugin")
      .config("spark.otel.exporter.otlp.endpoint", endpoint)
      .config("spark.otel.exporter.otlp.protocol", "http/protobuf")
      .config("spark.otel.service.name", serviceName)
      .config("spark.otel.connection.validate", "true")
      .config("spark.otel.traces.enabled", "true")
      .config("spark.otel.logs.enabled", "true")
      .config("spark.otel.metrics.enabled", "true")
      .config("spark.otel.task.mode", "full")
      .config("spark.otel.task.logs.sampling.rate", "1.0")
      .config("spark.otel.log.forwarding.enabled", "true")
      .config("spark.otel.log.level", "ERROR")
      .config("spark.otel.bsp.schedule.delay", "200")
      .config("spark.otel.bsp.export.timeout", "5000")
      .config("spark.otel.exporter.otlp.timeout", "5000")
      .config("spark.otel.metric.reader.interval", "500")
      .getOrCreate()

    try {
      spark.range(0, 64, 1, 4).createOrReplaceTempView("fidelity_source")
      val rows = spark.sql(
        "SELECT CAST(id % 4 AS INT) AS bucket, COUNT(*) AS cnt " +
          "FROM fidelity_source GROUP BY CAST(id % 4 AS INT) ORDER BY bucket"
      ).collect()
      rows.map(_.getLong(1)).sum shouldBe 64L

      LogManager.getLogger("spark.otel.fidelity.driver").error(driverLogMarker)
      val marker = executorLogMarker
      spark.sparkContext.parallelize(1 to 16, 4).mapPartitions { it =>
        LogManager.getLogger("spark.otel.fidelity.executor").error(marker)
        it
      }.count() shouldBe 16L
    } finally {
      spark.stop()
    }
  }

  private def replayEventLog(eventLogDir: NioPath): EventLogTruth = {
    val root = new HadoopPath(eventLogDir.toUri)
    val fs = root.getFileSystem(new Configuration())
    val reader = eventLogReader(fs, root).getOrElse {
      fail(s"No Spark event log reader for $eventLogDir")
    }
    val collector = new EventTruthCollector
    reader.listEventLogFiles.foreach { status =>
      val input = EventLogFileReader.openEventLog(status.getPath, fs)
      try {
        scala.io.Source.fromInputStream(input, StandardCharsets.UTF_8.name()).getLines().foreach { line =>
          if (line.trim.nonEmpty) collector.post(EventLogJson.sparkEventFromJson(line))
        }
      } finally {
        input.close()
      }
    }

    collector.snapshot(reader.listEventLogFiles.map(status => Paths.get(status.getPath.toUri)).toSeq)
  }

  private def eventLogReader(
      fs: org.apache.hadoop.fs.FileSystem,
      root: HadoopPath): Option[EventLogFileReader] =
    EventLogFileReader(fs, root).orElse {
      fs.listStatus(root)
        .filter(_.isDirectory)
        .flatMap(status => EventLogFileReader(fs, status.getPath))
        .headOption
    }

  private def waitForSignals(
      exportDir: NioPath,
      truth: EventLogTruth,
      driverLogMarker: String,
      executorLogMarker: String): OtlpSignals =
    eventually(timeoutMs = 60000L) {
      val signals = OtlpFileExport.read(exportDir, serviceName)
      Option.when(signalsReady(signals, truth, driverLogMarker, executorLogMarker))(signals)
    }

  private def signalsReady(
      signals: OtlpSignals,
      truth: EventLogTruth,
      driverLogMarker: String,
      executorLogMarker: String): Boolean =
    truth.sqlExecutionIds.subsetOf(signals.spans.flatMap(_.longAttr("spark.sql.execution.id")).toSet) &&
      truth.jobIds.subsetOf(signals.spans.filter(_.name.startsWith("spark.job")).flatMap(_.longAttr("spark.job.id")).map(_.toInt).toSet) &&
      truth.stageKeys.subsetOf(signals.spans.filter(_.name.startsWith("spark.stage")).map(_.stageKey).toSet) &&
      truth.taskIds.subsetOf(signals.spans.filter(_.name.startsWith("spark.task")).flatMap(_.longAttr("spark.task.id")).toSet) &&
      signals.metrics.hasMetric("spark.job.count") &&
      signals.metrics.hasMetric("spark.task.duration") &&
      signals.logs.exists(_.body == driverLogMarker) &&
      signals.logs.exists(_.body == executorLogMarker)

  private def waitForVictoria(serviceName: String, driverLogMarker: String, executorLogMarker: String): VictoriaResult =
    eventually(timeoutMs = 60000L) {
      val metrics = httpGet(
        s"${victoriaMetricsUrl()}/api/v1/series?match[]=${urlEncode(s"""{service_name="$serviceName"}""")}")
      val logs = httpPostForm(
        s"${victoriaLogsUrl()}/select/logsql/query",
        Map("query" -> s""""$driverLogMarker" OR "$executorLogMarker""""))
      val services = httpGet(s"${victoriaTracesUrl()}/select/jaeger/api/services")
      val operations = httpGet(
        s"${victoriaTracesUrl()}/select/jaeger/api/services/${urlEncode(serviceName)}/operations")

      Option.when(
        metrics.contains("spark_job_duration") &&
          metrics.contains("spark_task_duration") &&
          logs.contains(driverLogMarker) &&
          logs.contains(executorLogMarker) &&
          services.contains(serviceName) &&
          operations.contains("sql.query") &&
          operations.contains("spark.job") &&
          operations.contains("spark.stage")
      )(VictoriaResult(metrics, logs, services, operations))
    }

  private def eventually[A](timeoutMs: Long)(body: => Option[A]): A = {
    val deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(timeoutMs)

    def loop(lastFailure: Option[Throwable]): A =
      try {
        body match {
          case Some(value) => value
          case None if System.nanoTime() < deadline =>
            Thread.sleep(1000)
            loop(None)
          case None =>
            lastFailure.foreach(throw _)
            fail(s"Condition not met within ${timeoutMs}ms")
        }
      } catch {
        case e: Throwable if System.nanoTime() < deadline =>
          Thread.sleep(1000)
          loop(Some(e))
      }

    loop(None)
  }

  private def localExportDir(): NioPath =
    sys.env.get("SPARK_OTEL_LOCAL_EXPORT_DIR")
      .map(Paths.get(_))
      .getOrElse(Paths.get("..", "docker", "local-otel", "data", "otelcol").toAbsolutePath.normalize())

  private def victoriaMetricsUrl(): String =
    sys.env.getOrElse("VICTORIA_METRICS_URL", "http://127.0.0.1:8428")

  private def victoriaLogsUrl(): String =
    sys.env.getOrElse("VICTORIA_LOGS_URL", "http://127.0.0.1:9428")

  private def victoriaTracesUrl(): String =
    sys.env.getOrElse("VICTORIA_TRACES_URL", "http://127.0.0.1:10428")

  private def httpGet(url: String): String = {
    val conn = URI.create(url).toURL.openConnection().asInstanceOf[HttpURLConnection]
    conn.setConnectTimeout(3000)
    conn.setReadTimeout(3000)
    try {
      Using.resource(conn.getInputStream)(in => new String(in.readAllBytes(), StandardCharsets.UTF_8))
    } finally {
      conn.disconnect()
    }
  }

  private def httpPostForm(url: String, params: Map[String, String]): String = {
    val body = params.map { case (k, v) => s"${urlEncode(k)}=${urlEncode(v)}" }.mkString("&")
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    val conn = URI.create(url).toURL.openConnection().asInstanceOf[HttpURLConnection]
    conn.setConnectTimeout(3000)
    conn.setReadTimeout(3000)
    conn.setRequestMethod("POST")
    conn.setDoOutput(true)
    conn.setRequestProperty("Content-Type", "application/x-www-form-urlencoded")
    conn.setRequestProperty("Content-Length", bytes.length.toString)
    try {
      Using.resource(conn.getOutputStream)(_.write(bytes))
      Using.resource(conn.getInputStream)(in => new String(in.readAllBytes(), StandardCharsets.UTF_8))
    } finally {
      conn.disconnect()
    }
  }

  private def urlEncode(value: String): String =
    URLEncoder.encode(value, StandardCharsets.UTF_8.name())

  private def addCaptureAppender(captureAppender: CapturingAppender): Unit = {
    val logCtx = LogManager.getContext(false).asInstanceOf[LoggerContext]
    logCtx.getConfiguration.getRootLogger.addAppender(captureAppender, Level.ERROR, null)
    logCtx.updateLoggers()
  }

  private def removeCaptureAppender(captureAppender: CapturingAppender): Unit = {
    val logCtx = LogManager.getContext(false).asInstanceOf[LoggerContext]
    logCtx.getConfiguration.getRootLogger.removeAppender(captureAppender.getName)
    logCtx.updateLoggers()
  }

  private class CapturingAppender(name: String)
      extends AbstractAppender(name, null, null, true, Property.EMPTY_ARRAY) {
    val messages = new CopyOnWriteArrayList[String]()

    override def append(event: LogEvent): Unit = {
      if (event.getMessage != null) messages.add(event.getMessage.getFormattedMessage)
    }
  }

  private class EventTruthCollector extends SparkListener {
    private val appStarts = new CopyOnWriteArrayList[SparkListenerApplicationStart]()
    private val sqlStarts = new ConcurrentHashMap[Long, SparkListenerSQLExecutionStart]()
    private val sqlEnds = new ConcurrentHashMap[Long, SparkListenerSQLExecutionEnd]()
    private val jobStarts = new ConcurrentHashMap[Int, SparkListenerJobStart]()
    private val jobEnds = new ConcurrentHashMap[Int, SparkListenerJobEnd]()
    private val stageSubmitted = new ConcurrentHashMap[(Int, Int), SparkListenerStageSubmitted]()
    private val stageCompleted = new ConcurrentHashMap[(Int, Int), SparkListenerStageCompleted]()
    private val taskEnds = new CopyOnWriteArrayList[SparkListenerTaskEnd]()

    override def onApplicationStart(event: SparkListenerApplicationStart): Unit = appStarts.add(event)
    override def onJobStart(event: SparkListenerJobStart): Unit = jobStarts.put(event.jobId, event)
    override def onJobEnd(event: SparkListenerJobEnd): Unit = jobEnds.put(event.jobId, event)
    override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit =
      stageSubmitted.put((event.stageInfo.stageId, event.stageInfo.attemptNumber()), event)
    override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
      stageCompleted.put((event.stageInfo.stageId, event.stageInfo.attemptNumber()), event)
    override def onTaskEnd(event: SparkListenerTaskEnd): Unit = taskEnds.add(event)
    override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
      case e: SparkListenerSQLExecutionStart => sqlStarts.put(e.executionId, e)
      case e: SparkListenerSQLExecutionEnd   => sqlEnds.put(e.executionId, e)
      case _ =>
    }

    def post(event: SparkListenerEvent): Unit = event match {
      case e: SparkListenerApplicationStart => onApplicationStart(e)
      case e: SparkListenerJobStart         => onJobStart(e)
      case e: SparkListenerJobEnd           => onJobEnd(e)
      case e: SparkListenerStageSubmitted   => onStageSubmitted(e)
      case e: SparkListenerStageCompleted   => onStageCompleted(e)
      case e: SparkListenerTaskEnd          => onTaskEnd(e)
      case other                            => onOtherEvent(other)
    }

    def snapshot(eventLogFiles: Seq[NioPath]): EventLogTruth = {
      val appStart = appStarts.asScala.headOption.getOrElse(fail("Spark event log had no application start event"))
      val successfulJobIds = jobEnds.asScala.collect {
        case (jobId, end) if end.jobResult == JobSucceeded => jobId
      }.toSet
      val completedStageKeys = stageCompleted.asScala.keys.toSet
      val tasks = taskEnds.asScala.filter(event => completedStageKeys.contains((event.stageId, event.stageAttemptId))).toSeq

      EventLogTruth(
        appId = appStart.appId.getOrElse(""),
        appName = appStart.appName,
        eventLogFiles = eventLogFiles,
        sqlExecutionIds = sqlStarts.asScala.keySet.toSet.intersect(sqlEnds.asScala.keySet.toSet),
        jobIds = successfulJobIds,
        jobToSqlExecutionId = jobStarts.asScala.collect {
          case (jobId, start) if successfulJobIds.contains(jobId) =>
            Option(start.properties)
              .flatMap(p => Option(p.getProperty("spark.sql.execution.id")))
              .flatMap(value => scala.util.Try(value.toLong).toOption)
              .map(jobId -> _)
        }.flatten.toMap,
        stageKeys = completedStageKeys,
        stageToJobId = jobStarts.asScala.flatMap { case (jobId, start) =>
          start.stageInfos.map(info => (info.stageId, info.attemptNumber()) -> jobId)
        }.toMap.filter { case (stageKey, jobId) =>
          successfulJobIds.contains(jobId) && completedStageKeys.contains(stageKey)
        },
        stageTaskCounts = stageCompleted.asScala.map { case (key, event) =>
          key -> event.stageInfo.numTasks
        }.toMap,
        stageDurationMs = stageCompleted.asScala.flatMap { case (key, event) =>
          for {
            submitted <- event.stageInfo.submissionTime
            completed <- event.stageInfo.completionTime
          } yield key -> (completed - submitted)
        }.toMap,
        jobDurationMs = jobEnds.asScala.flatMap { case (jobId, end) =>
          Option(jobStarts.get(jobId)).map(start => jobId -> (end.time - start.time))
        }.toMap.filter { case (jobId, _) => successfulJobIds.contains(jobId) },
        stageTaskDurationMs = sumByStage(tasks)(_.taskInfo.duration),
        stageTaskGcMs = sumByStage(tasks)(event => Option(event.taskMetrics).map(_.jvmGCTime).getOrElse(0L)),
        taskIds = tasks.map(_.taskInfo.taskId).toSet)
    }

    private def sumByStage(events: Seq[SparkListenerTaskEnd])(value: SparkListenerTaskEnd => Long): Map[(Int, Int), Long] =
      events.groupBy(event => (event.stageId, event.stageAttemptId)).view.mapValues(_.map(value).sum).toMap
  }

  private object EventLogJson {
    private val module = Class.forName("org.apache.spark.util.JsonProtocol$")
      .getField("MODULE$")
      .get(null)
    private val sparkEventFromJsonMethod = module.getClass.getMethod("sparkEventFromJson", classOf[String])

    def sparkEventFromJson(line: String): SparkListenerEvent =
      sparkEventFromJsonMethod.invoke(module, line).asInstanceOf[SparkListenerEvent]
  }
}

private object LocalOssOtlpFidelitySuite {

  final case class FidelityResult(
      truth: EventLogTruth,
      signals: OtlpSignals,
      victoria: VictoriaResult,
      naturalLogs: Seq[String],
      driverLogMarker: String,
      executorLogMarker: String)

  final case class VictoriaResult(
      metricsResponse: String,
      logsResponse: String,
      traceServicesResponse: String,
      traceOperationsResponse: String)

  final case class EventLogTruth(
      appId: String,
      appName: String,
      eventLogFiles: Seq[NioPath],
      sqlExecutionIds: Set[Long],
      jobIds: Set[Int],
      jobToSqlExecutionId: Map[Int, Long],
      stageKeys: Set[(Int, Int)],
      stageToJobId: Map[(Int, Int), Int],
      stageTaskCounts: Map[(Int, Int), Int],
      stageDurationMs: Map[(Int, Int), Long],
      jobDurationMs: Map[Int, Long],
      stageTaskDurationMs: Map[(Int, Int), Long],
      stageTaskGcMs: Map[(Int, Int), Long],
      taskIds: Set[Long]) {
    def stageIds: Set[Long] = stageKeys.map { case (stageId, _) => stageId.toLong }
  }

  final case class OtlpSignals(
      spans: Seq[OtlpSpan],
      metrics: OtlpMetrics,
      logs: Seq[OtlpLog])

  final case class OtlpSpan(name: String, traceId: String, spanId: String, parentSpanId: String, attrs: Map[String, String]) {
    def longAttr(key: String): Option[Long] = attrs.get(key).flatMap(value => scala.util.Try(value.toLong).toOption)
    def stageKey: (Int, Int) =
      (longAttr("spark.stage.id").get.toInt, longAttr("spark.stage.attempt.id").get.toInt)
  }

  final case class OtlpLog(body: String, attrs: Map[String, String]) {
    def stringAttr(key: String): Option[String] = attrs.get(key)
    def longAttr(key: String): Option[Long] = attrs.get(key).flatMap(value => scala.util.Try(value.toLong).toOption)
  }

  final case class OtlpMetrics(points: Seq[MetricPoint]) {
    def hasMetric(name: String): Boolean = points.exists(_.name == name)

    def sumMaxBy(metricName: String, attr: String): Map[Long, Long] =
      points
        .filter(point => point.name == metricName && point.kind == "sum")
        .flatMap(point => point.longAttr(attr).map(_ -> point.roundedSum))
        .groupBy(_._1)
        .view
        .mapValues(_.map(_._2).max)
        .toMap

    def histogramMaxBy(metricName: String, attr: String): Map[Long, MetricPoint] =
      points
        .filter(point => point.name == metricName && point.kind == "histogram")
        .flatMap(point => point.longAttr(attr).map(_ -> point))
        .groupBy(_._1)
        .view
        .mapValues(_.map(_._2).maxBy(point => (point.sum, point.count)))
        .toMap

    def histogramMaxByStage(metricName: String): Map[(Int, Int), MetricPoint] =
      points
        .filter(point => point.name == metricName && point.kind == "histogram")
        .flatMap(point => point.stageKey.map(_ -> point))
        .groupBy(_._1)
        .view
        .mapValues(_.map(_._2).maxBy(point => (point.sum, point.count)))
        .toMap
  }

  final case class MetricPoint(name: String, kind: String, attrs: Map[String, String], count: Int, sum: Double) {
    def roundedSum: Long = math.round(sum)
    def longAttr(key: String): Option[Long] = attrs.get(key).flatMap(value => scala.util.Try(value.toLong).toOption)
    def stageKey: Option[(Int, Int)] =
      for {
        stageId <- longAttr("spark.stage.id")
        attemptId <- longAttr("spark.stage.attempt.id")
      } yield (stageId.toInt, attemptId.toInt)
  }

  object OtlpFileExport {
    private val mapper = new ObjectMapper()

    def read(exportDir: NioPath, serviceName: String): OtlpSignals = {
      val files =
        if (Files.isDirectory(exportDir)) {
          val stream = Files.list(exportDir)
          try stream.iterator().asScala.filter(path => Files.isRegularFile(path)).toSeq
          finally stream.close()
        } else {
          Seq.empty
        }
      val nodes = files.flatMap(readNodes)
      OtlpSignals(
        spans = nodes.flatMap(readSpans(_, serviceName)),
        metrics = OtlpMetrics(nodes.flatMap(readMetrics(_, serviceName))),
        logs = nodes.flatMap(readLogs(_, serviceName)))
    }

    private def readNodes(path: NioPath): Seq[JsonNode] = {
      val stream = Files.lines(path)
      try stream.iterator().asScala.filter(_.trim.nonEmpty).map(mapper.readTree).toSeq
      finally stream.close()
    }

    private def readSpans(root: JsonNode, serviceName: String): Seq[OtlpSpan] =
      array(root, "resourceSpans").filter(resourceMatches(_, serviceName)).flatMap { resource =>
        array(resource, "scopeSpans").flatMap { scope =>
          array(scope, "spans").map { span =>
            OtlpSpan(
              name = text(span, "name"),
              traceId = text(span, "traceId"),
              spanId = text(span, "spanId"),
              parentSpanId = text(span, "parentSpanId"),
              attrs = attributes(span))
          }
        }
      }

    private def readMetrics(root: JsonNode, serviceName: String): Seq[MetricPoint] =
      array(root, "resourceMetrics").filter(resourceMatches(_, serviceName)).flatMap { resource =>
        array(resource, "scopeMetrics").flatMap { scope =>
          array(scope, "metrics").flatMap(readMetric)
        }
      }

    private def readMetric(metric: JsonNode): Seq[MetricPoint] = {
      val name = text(metric, "name")
      array(metric.path("sum"), "dataPoints").map { point =>
        MetricPoint(name, "sum", attributes(point), count = 1, sum = numericValue(point))
      } ++ array(metric.path("histogram"), "dataPoints").map { point =>
        MetricPoint(name, "histogram", attributes(point), count = longText(point, "count").toInt, sum = doubleText(point, "sum"))
      }
    }

    private def readLogs(root: JsonNode, serviceName: String): Seq[OtlpLog] =
      array(root, "resourceLogs").filter(resourceMatches(_, serviceName)).flatMap { resource =>
        array(resource, "scopeLogs").flatMap { scope =>
          array(scope, "logRecords").map { log =>
            OtlpLog(
              body = valueText(log.path("body")),
              attrs = attributes(log))
          }
        }
      }

    private def resourceMatches(resourceNode: JsonNode, serviceName: String): Boolean =
      attributes(resourceNode.path("resource")).get("service.name").contains(serviceName)

    private def attributes(node: JsonNode): Map[String, String] =
      array(node, "attributes").map(kv => text(kv, "key") -> valueText(kv.path("value"))).toMap

    private def valueText(value: JsonNode): String =
      Option(value).filterNot(_.isMissingNode).flatMap { node =>
        Seq("stringValue", "intValue", "doubleValue", "boolValue").find(node.has).map(field => text(node, field))
      }.getOrElse("")

    private def numericValue(point: JsonNode): Double =
      if (point.has("asInt")) longText(point, "asInt").toDouble
      else if (point.has("asDouble")) doubleText(point, "asDouble")
      else 0.0

    private def array(node: JsonNode, field: String): Seq[JsonNode] =
      Option(node.path(field)).filter(_.isArray).map(_.elements().asScala.toSeq).getOrElse(Seq.empty)

    private def text(node: JsonNode, field: String): String =
      Option(node.path(field)).filterNot(_.isMissingNode).map(_.asText()).getOrElse("")

    private def longText(node: JsonNode, field: String): Long =
      scala.util.Try(text(node, field).toLong).getOrElse(0L)

    private def doubleText(node: JsonNode, field: String): Double =
      scala.util.Try(text(node, field).toDouble).getOrElse(0.0)
  }

  implicit class MapValuesCompat[K, V](values: Map[K, V]) {
    def mapValuesCompat[U](f: V => U): Map[K, U] =
      values.iterator.map { case (k, v) => k -> f(v) }.toMap
  }
}
