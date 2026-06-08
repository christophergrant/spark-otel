package com.databrickslabs.otel.spark.trace

import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.api.trace.{Span, SpanContext, StatusCode, TraceFlags, TraceState, Tracer}
import io.opentelemetry.context.Context
import org.apache.spark.internal.Logging

import java.util.Properties
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}

/** Central correlation engine for trace hierarchy: SQL → Job → Stage. */
class SpanManager(tracer: Tracer, val sparkUiUrl: Option[String] = None) extends Logging {
  // Pre-allocated AttributeKey instances for span link attributes
  private val LinkTypeKey = AttributeKey.stringKey("spark.link.type")
  private val PreviousAttemptKey = AttributeKey.longKey("spark.stage.previous_attempt")
  private val ParentStageIdKey = AttributeKey.longKey("spark.stage.parent_id")
  private val StageOperatorsKey = AttributeKey.stringArrayKey("spark.stage.operators")
  private val PhotonFallbackReasonsKey = AttributeKey.stringArrayKey("spark.sql.photon.fallback_reasons")
  private val PhotonFallbackExpressionsKey = AttributeKey.stringArrayKey("spark.sql.photon.fallback_expressions")

  // Active span storage
  private val sqlSpans = new ConcurrentHashMap[Long, Span]()       // executionId -> span
  private val jobSpans = new ConcurrentHashMap[Int, Span]()        // jobId -> span
  private val stageSpans = new ConcurrentHashMap[(Int, Int), Span]() // (stageId, attemptId) -> span
  private val completedSqlSpanContexts = new ConcurrentHashMap[Long, SpanContext]()
  private val completedSqlOrder = new ConcurrentLinkedQueue[Long]()
  private val MaxCompletedSqlContexts = 1000

  // Correlation maps
  private val jobToSql = new ConcurrentHashMap[Int, Long]()        // jobId -> executionId
  private val stageToJob = new ConcurrentHashMap[Int, Int]()       // stageId -> jobId
  private val sqlRunContexts = new ConcurrentHashMap[Long, DatabricksRunContext]()
  private val jobRunContexts = new ConcurrentHashMap[Int, DatabricksRunContext]()
  private val stageRunContexts = new ConcurrentHashMap[Int, DatabricksRunContext]()

  // Contexts for task attachment
  private val stageContexts = new ConcurrentHashMap[(Int, Int), Context]() // (stageId, attemptId) -> context

  // Completed stage span contexts for span links (retry + shuffle dependency).
  // Bounded: only keep contexts for recent stages to avoid unbounded growth on
  // long-running clusters (Databricks notebooks, streaming jobs).
  private val completedStageSpanContexts = new ConcurrentHashMap[(Int, Int), SpanContext]()
  private val latestStageSpanContext = new ConcurrentHashMap[Int, SpanContext]() // stageId -> latest attempt
  private val MaxCompletedStages = 1000
  private val completedStageOrder = new ConcurrentLinkedQueue[(Int, Int)]()

  // --- SQL spans ---

  def startSqlSpan(
      executionId: Long,
      description: String,
      physicalPlan: String,
      jobGroupId: Option[String] = None,
      jobTags: Set[String] = Set.empty
  ): Unit = {
    completedSqlSpanContexts.remove(executionId)
    val readsDeltaLog = physicalPlan != null && physicalPlan.contains("_delta_log")
    val runContext = DatabricksRunContext.extractFromTags(jobTags)

    val builder = tracer
      .spanBuilder(s"sql.query $executionId")
      .setAttribute("spark.sql.execution.id", executionId)
      .setAttribute("spark.sql.reads_delta_log", readsDeltaLog)
    jobGroupId.foreach(g => builder.setAttribute("spark.sql.job_group_id", g))

    // Photon analysis (Databricks). The physical plan contains a structured
    // "== Photon Explanation ==" section that tells us exactly whether the query
    // is fully supported and, if not, which expressions caused fallback.
    if (physicalPlan != null && physicalPlan.contains("Photon")) {
      builder.setAttribute("spark.sql.photon.enabled", true)
      val explanation = extractPhotonExplanation(physicalPlan)
      builder.setAttribute("spark.sql.photon.fully_supported", explanation.fullySupported)
      if (explanation.fallbackReasons.nonEmpty) {
        import scala.jdk.CollectionConverters._
        builder.setAttribute(PhotonFallbackReasonsKey, explanation.fallbackReasons.asJava)
        builder.setAttribute(PhotonFallbackExpressionsKey, explanation.fallbackExpressions.asJava)
      }
    }
    sparkUiUrl.foreach(url => builder.setAttribute("spark.sql.ui.url", s"$url/SQL/execution/?id=$executionId"))

    // Attach remote parent from PySpark trace context propagated via spark.addTag()
    extractTraceparent(jobTags).foreach { ctx =>
      builder.setParent(ctx)
    }
    runContext.foreach(_.setSpanAttributes(builder))

    val span = builder.startSpan()
    sqlSpans.put(executionId, span)
    runContext.foreach(sqlRunContexts.put(executionId, _))
  }

  def endSqlSpan(executionId: Long, errorMessage: Option[String]): Unit = {
    val span = sqlSpans.remove(executionId)
    sqlRunContexts.remove(executionId)
    if (span != null) {
      completedSqlSpanContexts.put(executionId, span.getSpanContext)
      completedSqlOrder.add(executionId)
      evictCompletedSqlContexts()
      errorMessage match {
        case Some(msg) => span.setStatus(StatusCode.ERROR, msg)
        case None      => span.setStatus(StatusCode.OK)
      }
      span.end()
    }
  }

  // --- Job spans ---

  def startJobSpan(jobId: Int, sqlExecutionId: Option[Long], stageIds: Seq[Int], jobProperties: Properties = null): Unit = {
    val builder = tracer.spanBuilder(s"spark.job $jobId")
      .setAttribute("spark.job.id", jobId.toLong)

    // Check for remote trace context from PySpark (via spark.addTag / job properties)
    val remoteContext = extractTraceparentFromProperties(jobProperties)
    val propertyRunContext = DatabricksRunContext.extractFromProperties(jobProperties)

    // Link to parent SQL span if present
    var hasParent = false
    var linkedRunContext: Option[DatabricksRunContext] = None
    sqlExecutionId.foreach { execId =>
      jobToSql.put(jobId, execId)

      // Late-bind: if the SQL span was created without a remote parent (Connect/Databricks
      // race where jobTags is empty at SQLExecutionStart time) but we now have a traceparent
      // from the job properties, rebind the SQL span in place so the full trace tree
      // (SQL → Job → Stage) joins the Python trace without duplicating the SQL span.
      //
      // Uses compute() to make the check-end-replace atomic w.r.t. the sqlSpans map,
      // preventing a race where two concurrent jobs for the same SQL execution both
      // trigger rebindSqlSpan (TLA+ spec: LateBindTraceContext, AtMostOneRebind).
      remoteContext.foreach { ctx =>
        rebindSqlSpanIfRoot(execId, ctx)
      }
      propertyRunContext.foreach { ctx =>
        annotateSqlSpanWithRunContext(execId, ctx)
        sqlRunContexts.put(execId, ctx)
      }

      val sqlSpan = sqlSpans.get(execId)
      if (sqlSpan != null) {
        builder.setParent(Context.current().`with`(sqlSpan))
        hasParent = true
      }
      linkedRunContext = Option(sqlRunContexts.get(execId))
    }

    // For jobs without a SQL parent, check for remote trace context from PySpark
    if (!hasParent) {
      remoteContext.foreach { ctx =>
        builder.setParent(ctx)
      }
    }

    val runContext = Seq(propertyRunContext, linkedRunContext).flatten.reduceOption(_.merge(_))
    runContext.foreach { ctx =>
      ctx.setSpanAttributes(builder)
      jobRunContexts.put(jobId, ctx)
    }

    // Track stage→job mapping
    stageIds.foreach { stageId =>
      stageToJob.put(stageId, jobId)
      runContext.foreach(stageRunContexts.put(stageId, _))
    }

    val span = builder.startSpan()
    jobSpans.put(jobId, span)
  }

  def endJobSpan(jobId: Int, succeeded: Boolean, result: String = ""): Unit = {
    val span = jobSpans.remove(jobId)
    if (span != null) {
      if (!succeeded) {
        span.setStatus(StatusCode.ERROR, "Job failed")
      } else {
        span.setStatus(StatusCode.OK)
      }
      span.end()
    }
    jobToSql.remove(jobId)
  }

  def cleanupJob(jobId: Int): Unit = {
    jobRunContexts.remove(jobId)
  }

  // --- Stage spans ---

  def startStageSpan(
      stageId: Int,
      attemptId: Int,
      name: String,
      numTasks: Int,
      operators: Seq[String] = Seq.empty,
      parentStageIds: Seq[Int] = Seq.empty
  ): Unit = {
    val key = (stageId, attemptId)
    val builder = tracer.spanBuilder(s"spark.stage $stageId.$attemptId")
      .setAttribute("spark.stage.id", stageId.toLong)
      .setAttribute("spark.stage.attempt.id", attemptId.toLong)
      .setAttribute("spark.stage.num_tasks", numTasks.toLong)
    if (operators.nonEmpty) {
      import scala.jdk.CollectionConverters._
      builder.setAttribute(StageOperatorsKey, operators.asJava)
    }
    currentStageRunContext(stageId).foreach(_.setSpanAttributes(builder))

    // Link to parent job span
    val jobId: java.lang.Integer = stageToJob.get(stageId)
    if (jobId != null) {
      val jobSpan = jobSpans.get(jobId.intValue())
      if (jobSpan != null) {
        builder.setParent(Context.current().`with`(jobSpan))
      }
    }

    // Link to previous attempt on retry
    if (attemptId > 0) {
      val prevCtx = completedStageSpanContexts.get((stageId, attemptId - 1))
      if (prevCtx != null) {
        val linkAttrs = Attributes.builder()
          .put(LinkTypeKey, "retry")
          .put(PreviousAttemptKey, (attemptId - 1).toLong: java.lang.Long)
          .build()
        builder.addLink(prevCtx, linkAttrs)
      }
    }

    // Link to parent stages (shuffle/data dependencies)
    parentStageIds.foreach { parentId =>
      val parentCtx = latestStageSpanContext.get(parentId)
      if (parentCtx != null) {
        val linkAttrs = Attributes.builder()
          .put(LinkTypeKey, "shuffle_dependency")
          .put(ParentStageIdKey, parentId.toLong: java.lang.Long)
          .build()
        builder.addLink(parentCtx, linkAttrs)
      }
    }

    val span = builder.startSpan()
    stageSpans.put(key, span)
    stageContexts.put(key, Context.current().`with`(span))
  }

  def endStageSpan(
      stageId: Int,
      attemptId: Int,
      succeeded: Boolean,
      failureReason: Option[String],
      accumulables: Map[String, Long] = Map.empty
  ): Unit = {
    val key = (stageId, attemptId)
    val span = stageSpans.remove(key)
    if (span != null) {
      // Store span context for links (retry + dependency) before ending.
      // Evict oldest entries if the map grows too large.
      val spanCtx = span.getSpanContext
      completedStageSpanContexts.put(key, spanCtx)
      completedStageOrder.add(key)
      latestStageSpanContext.put(stageId, spanCtx)
      evictCompletedStageContexts()

      if (!succeeded) {
        span.setStatus(StatusCode.ERROR, failureReason.getOrElse("Stage failed"))
      } else {
        span.setStatus(StatusCode.OK)
      }
      accumulables.foreach { case (name, value) =>
        span.setAttribute(name, value)
      }
      span.end()
    }
    stageContexts.remove(key)
  }

  /** Get the OTel Context for a stage, used to correlate task logs/spans. */
  def getStageContext(stageId: Int, attemptId: Int): Option[Context] =
    Option(stageContexts.get((stageId, attemptId)))

  def getStageRunContext(stageId: Int, attemptId: Int): Option[DatabricksRunContext] =
    currentStageRunContext(stageId)

  def getJobRunContext(jobId: Int): Option[DatabricksRunContext] =
    Option(jobRunContexts.get(jobId))

  /** Get the OTel Context for a SQL execution, including recently-completed spans. */
  def getSqlContext(executionId: Long): Option[Context] =
    Option(sqlSpans.get(executionId))
      .map(span => Context.root().`with`(Span.wrap(span.getSpanContext)))
      .orElse(
        Option(completedSqlSpanContexts.get(executionId))
          .map(spanContext => Context.root().`with`(Span.wrap(spanContext)))
      )

  /** Clean up stage state for a specific attempt on stage completion.
   *
   *  Only removes the stageToJob mapping when no other attempts for this stage
   *  are still active (in-progress retry attempts must not be disrupted). */
  def cleanupStage(stageId: Int, attemptId: Int): Unit = {
    val key = (stageId, attemptId)
    stageContexts.remove(key)
    stageSpans.remove(key)
    // completedStageSpanContexts and latestStageSpanContext are intentionally
    // kept — they serve as link targets for retry and shuffle dependency spans.
    // They are bounded by MaxCompletedStages eviction in evictCompletedStageContexts.

    // Only remove the stageToJob mapping if no other attempts are still active.
    val hasOtherAttempts = stageSpans.keySet().stream().anyMatch(k => k._1 == stageId)
    if (!hasOtherAttempts) {
      stageToJob.remove(stageId)
      stageRunContexts.remove(stageId)
    }
  }

  private def evictCompletedStageContexts(): Unit = {
    while (completedStageSpanContexts.size() > MaxCompletedStages) {
      val evictKey = completedStageOrder.poll()
      if (evictKey == null) return
      val removedCtx = completedStageSpanContexts.remove(evictKey)
      if (removedCtx != null) {
        val stageId = evictKey._1
        val latest = latestStageSpanContext.get(stageId)
        if (latest == removedCtx) {
          val replacement = findLatestCompletedStageContext(stageId)
          if (replacement != null) latestStageSpanContext.put(stageId, replacement)
          else latestStageSpanContext.remove(stageId)
        }
      }
    }
  }

  private def evictCompletedSqlContexts(): Unit = {
    while (completedSqlSpanContexts.size() > MaxCompletedSqlContexts) {
      val executionId: java.lang.Long = completedSqlOrder.poll()
      if (executionId == null) return
      completedSqlSpanContexts.remove(executionId)
    }
  }

  private def findLatestCompletedStageContext(stageId: Int): SpanContext = {
    val it = completedStageSpanContexts.entrySet().iterator()
    var maxAttempt = Int.MinValue
    var ctx: SpanContext = null
    while (it.hasNext) {
      val entry = it.next()
      val key = entry.getKey
      if (key._1 == stageId && key._2 > maxAttempt) {
        maxAttempt = key._2
        ctx = entry.getValue
      }
    }
    ctx
  }

  // --- Late-bind helpers for Connect/Databricks context propagation ---

  /**
   * Check if a span is a root span (no remote parent).
   * On Connect/Databricks, the SQL span may be created before the traceparent
   * arrives in the job properties; if so, it's a root with parent "0000000000000000".
   */
  private def isRootSpan(span: Span): Boolean = {
    try {
      val ctx = span.getSpanContext
      if (!ctx.isValid) return true
      // ReadableSpan (SDK impl) exposes getParentSpanContext
      span match {
        case rs: io.opentelemetry.sdk.trace.ReadableSpan =>
          val parentCtx = rs.getParentSpanContext
          parentCtx == null || !parentCtx.isValid
        case _ => false // Can't determine — be conservative
      }
    } catch {
      case _: Exception => false
    }
  }

  /**
   * Atomically re-parent a SQL span under a remote context, if and only if
   * the current span is still a root span (no remote parent).
   *
   * Uses ConcurrentHashMap.compute() so that the check-and-update sequence is
   * atomic w.r.t. the sqlSpans map.
   *
   * See TLA+ spec: LateBindTraceContext (AtMostOneRebind invariant).
   */
  private def rebindSqlSpanIfRoot(executionId: Long, remoteCtx: Context): Unit = {
    sqlSpans.compute(executionId, new java.util.function.BiFunction[Long, Span, Span] {
      override def apply(key: Long, existingSpan: Span): Span = {
        // null means removed by endSqlSpan — nothing to rebind (keep removed)
        if (existingSpan == null) return null

        // Already has remote context or isn't a root — keep as-is
        if (existingSpan.getSpanContext.isRemote || !isRootSpan(existingSpan))
          return existingSpan

        existingSpan match {
          case rs: io.opentelemetry.sdk.trace.ReadableSpan =>
            lateBindSqlSpan(rs, remoteCtx)
            existingSpan

          case _ => existingSpan // Can't introspect — keep existing span
        }
      }
    })
  }

  /**
   * Update the started SQL span in place so it keeps its original timing and
   * attributes while inheriting the remote trace context.
   */
  private def lateBindSqlSpan(span: io.opentelemetry.sdk.trace.ReadableSpan, remoteCtx: Context): Boolean = {
    val remoteParent = Span.fromContext(remoteCtx).getSpanContext
    if (!remoteParent.isValid) return false

    try {
      val currentSpanContext = span.getSpanContext
      val updatedSpanContext = SpanContext.create(
        remoteParent.getTraceId,
        currentSpanContext.getSpanId,
        currentSpanContext.getTraceFlags,
        currentSpanContext.getTraceState
      )
      setDeclaredField(span.asInstanceOf[AnyRef], "context", updatedSpanContext)
      setDeclaredField(span.asInstanceOf[AnyRef], "parentSpanContext", remoteParent)
      true
    } catch {
      case e: Exception =>
        logWarning(s"Failed to late-bind SQL span ${span.getName}: ${e.getMessage}")
        false
    }
  }

  private def setDeclaredField(target: AnyRef, fieldName: String, value: Any): Unit = {
    var cls: Class[_] = target.getClass
    var field: java.lang.reflect.Field = null
    while (cls != null && field == null) {
      try {
        field = cls.getDeclaredField(fieldName)
      } catch {
        case _: NoSuchFieldException =>
          cls = cls.getSuperclass
      }
    }

    if (field == null) {
      throw new NoSuchFieldException(s"${target.getClass.getName}.$fieldName")
    }

    field.setAccessible(true)
    field.set(target, value.asInstanceOf[AnyRef])
  }

  // --- Remote trace context extraction ---

  private val TraceparentPrefix = "traceparent:"

  /**
   * Extract W3C traceparent from Spark job tags (Set[String]).
   * Tags from spark.addTag() are wrapped by Spark with session/thread metadata,
   * so we search for any tag containing "traceparent:" and extract the value.
   * Works for both classic SparkSession.addTag() and Spark Connect.
   */
  private[spark] def extractTraceparent(jobTags: Set[String]): Option[Context] = {
    if (jobTags == null || jobTags.isEmpty) return None
    jobTags
      .collectFirst {
        case tag if tag.contains(TraceparentPrefix) =>
          tag.substring(tag.indexOf(TraceparentPrefix) + TraceparentPrefix.length)
      }
      .flatMap(parseTraceparent)
  }

  /**
   * Extract traceparent from job properties (spark.job.tags comma-separated string
   * or a direct "traceparent" local property set via sc.setLocalProperty).
   */
  private def extractTraceparentFromProperties(properties: Properties): Option[Context] = {
    if (properties == null) return None
    // First check for direct local property (classic sc.setLocalProperty("traceparent", ...))
    val direct = properties.getProperty("traceparent")
    if (direct != null && direct.nonEmpty) return parseTraceparent(direct)
    // Fall back to spark.job.tags (from spark.addTag())
    val tags = properties.getProperty("spark.job.tags")
    if (tags == null || tags.isEmpty) return None
    tags.split(",")
      .collectFirst {
        case tag if tag.contains(TraceparentPrefix) =>
          tag.substring(tag.indexOf(TraceparentPrefix) + TraceparentPrefix.length)
      }
      .flatMap(parseTraceparent)
  }

  private def currentStageRunContext(stageId: Int): Option[DatabricksRunContext] =
    Option(stageRunContexts.get(stageId))
      .orElse(Option(stageToJob.get(stageId)).flatMap(jobId => Option(jobRunContexts.get(jobId.intValue()))))

  private def annotateSqlSpanWithRunContext(executionId: Long, runContext: DatabricksRunContext): Unit = {
    val sqlSpan = sqlSpans.get(executionId)
    if (sqlSpan == null) return
    runContext.jobRunId.foreach(sqlSpan.setAttribute(DatabricksRunContext.JobRunIdKey, _))
    runContext.taskRunId.foreach(sqlSpan.setAttribute(DatabricksRunContext.TaskRunIdKey, _))
  }

  // --- Photon Explanation parsing ---

  private[trace] case class PhotonExplanation(
      fullySupported: Boolean,
      fallbackReasons: Seq[String],
      fallbackExpressions: Seq[String]
  )

  /**
   * Parse the "== Photon Explanation ==" section from a Databricks physical plan.
   *
   * The section appears at the end of the plan and has two forms:
   *   "The query is fully supported by Photon."
   * or:
   *   "Photon does not fully support the query because:\n\t<expr> is not supported:\n\t\t<reason>"
   *
   * Expression names are extracted from backtick-quoted identifiers in the reason lines.
   */
  private[trace] def extractPhotonExplanation(physicalPlan: String): PhotonExplanation = {
    val marker = "== Photon Explanation =="
    val idx = physicalPlan.indexOf(marker)
    if (idx < 0) return PhotonExplanation(fullySupported = false, Seq.empty, Seq.empty)

    val section = physicalPlan.substring(idx + marker.length).trim

    if (section.startsWith("The query is fully supported by Photon")) {
      return PhotonExplanation(fullySupported = true, Seq.empty, Seq.empty)
    }

    // Parse fallback reasons. Each reason block starts with a tab-indented line
    // containing "is not supported:" and is followed by a double-tab detail line.
    val reasons = scala.collection.mutable.ArrayBuffer.empty[String]
    val expressions = scala.collection.mutable.LinkedHashSet.empty[String]
    val ExprPattern = """`(\w+)`""".r

    for (line <- section.linesIterator) {
      val trimmed = line.trim
      if (trimmed.contains("is not supported")) {
        reasons += trimmed
      } else if (trimmed.contains("is currently unimplemented") || trimmed.contains("is not yet supported")) {
        // Detail line — extract the expression name from backticks
        ExprPattern.findFirstMatchIn(trimmed).foreach(m => expressions += m.group(1))
        // Append to last reason if present for a combined message
        if (reasons.nonEmpty) {
          reasons(reasons.length - 1) = reasons.last + " — " + trimmed
        }
      }
    }

    // Also extract expression names from the "is not supported" lines themselves
    reasons.foreach { r =>
      ExprPattern.findFirstMatchIn(r).foreach(m => expressions += m.group(1))
    }

    PhotonExplanation(
      fullySupported = false,
      fallbackReasons = reasons.toSeq,
      fallbackExpressions = expressions.toSeq
    )
  }

  /**
   * Force-end all in-flight spans with ERROR status on shutdown.
   *
   * Called from onApplicationEnd to ensure orphaned spans (e.g. jobs that never
   * received a completion event) are exported rather than silently lost.
   * Ends in bottom-up order: stages → jobs → SQL, so parent durations
   * always encompass their children.
   *
   * @return count of spans that were force-ended
   */
  def drainOrphanedSpans(): Int = {
    var drained = 0

    // Stages first (leaf spans)
    val stageIt = stageSpans.entrySet().iterator()
    while (stageIt.hasNext) {
      val entry = stageIt.next()
      val span = entry.getValue
      stageIt.remove()
      span.setAttribute("spark.span.orphaned", true)
      span.setStatus(StatusCode.ERROR, "Span orphaned at application shutdown")
      span.end()
      drained += 1
    }

    // Jobs next
    val jobIt = jobSpans.entrySet().iterator()
    while (jobIt.hasNext) {
      val entry = jobIt.next()
      val span = entry.getValue
      jobIt.remove()
      span.setAttribute("spark.span.orphaned", true)
      span.setStatus(StatusCode.ERROR, "Span orphaned at application shutdown")
      span.end()
      drained += 1
    }

    // SQL last (root spans)
    val sqlIt = sqlSpans.entrySet().iterator()
    while (sqlIt.hasNext) {
      val entry = sqlIt.next()
      val span = entry.getValue
      sqlIt.remove()
      span.setAttribute("spark.span.orphaned", true)
      span.setStatus(StatusCode.ERROR, "Span orphaned at application shutdown")
      span.end()
      drained += 1
    }

    // Clear correlation maps
    jobToSql.clear()
    stageToJob.clear()
    stageContexts.clear()
    completedSqlSpanContexts.clear()

    drained
  }

  /** Parse W3C traceparent (00-{traceId}-{spanId}-{flags}) into an OTel Context. */
  private[spark] def parseTraceparent(traceparent: String): Option[Context] = {
    val parts = traceparent.split("-")
    if (parts.length != 4 || parts(0) != "00") return None
    val traceId = parts(1)
    val spanId = parts(2)
    val flags = parts(3)
    if (traceId.length != 32 || spanId.length != 16 || flags.length != 2) return None
    try {
      val spanContext = SpanContext.createFromRemoteParent(
        traceId,
        spanId,
        TraceFlags.fromByte(Integer.parseInt(flags, 16).toByte),
        TraceState.getDefault
      )
      if (!spanContext.isValid) return None
      Some(Context.root().`with`(Span.wrap(spanContext)))
    } catch {
      case _: Exception => None
    }
  }

}
