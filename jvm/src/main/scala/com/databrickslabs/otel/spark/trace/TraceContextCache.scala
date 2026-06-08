package com.databrickslabs.otel.spark.trace

import io.opentelemetry.api.trace.{Span, SpanContext, TraceFlags, TraceState}
import io.opentelemetry.context.Context
import org.apache.spark.api.plugin.PluginContext

import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, Executors}
import scala.util.control.NonFatal

/**
 * Executor-side cache for trace contexts fetched from the driver via SparkPlugin RPC.
 *
 * Initialised by [[com.databrickslabs.otel.spark.OtelLogPlugin]]'s executor plugin.
 * Queried by [[com.databrickslabs.otel.spark.OtelLog4jAppender]] on every log event
 * emitted from a task thread.
 *
 * One RPC per (stageId, attemptId) — subsequent logs for the same stage use the cache.
 * If the RPC fails or the driver has no context, the result (None) is cached to avoid
 * repeated failures.
 */
object TraceContextCache {

  @volatile private var pluginCtx: PluginContext = _
  private val DefaultMaxEntries = 8192
  @volatile private[spark] var maxEntries: Int = DefaultMaxEntries

  // Cache: key → Some(context) if resolved, None if unavailable.
  // Using Option[Context] as the value to distinguish "not yet fetched" (absent)
  // from "fetched but unavailable" (present as None).
  private val cache = new ConcurrentHashMap[(Int, Int), Option[Context]]()
  private val insertionOrder = new ConcurrentLinkedQueue[(Int, Int)]()
  private val pendingFetches = ConcurrentHashMap.newKeySet[(Int, Int)]()
  private val fetcher = Executors.newSingleThreadExecutor { r: Runnable =>
    val t = new Thread(r, "spark-otel-trace-context-cache")
    t.setDaemon(true)
    t
  }

  /** Initialize with the plugin context. First caller wins — safe for multiple plugins. */
  def init(ctx: PluginContext): Unit = {
    if (pluginCtx == null) pluginCtx = ctx
  }

  /**
   * Get the OTel Context for a stage, fetching from the driver on cache miss.
   * Returns None if the context is unavailable or if the RPC fails.
   */
  def getContext(stageId: Int, attemptId: Int): Option[Context] = {
    val key = (stageId, attemptId)
    val cached = cache.get(key)
    if (cached != null) return cached

    val ctx = pluginCtx
    if (ctx == null) return None

    cacheResult(key, fetchContext(ctx, key))
  }

  /**
   * Get the cached context without blocking the current thread on SparkPlugin
   * RPC. On cache miss, schedules a background fetch and returns None.
   *
   * This is the safe path for Log4j appenders: Spark's normal log appenders run
   * on the caller thread, so OTel log enrichment must not delay natural driver
   * or executor log emission.
   */
  def getContextNonBlocking(stageId: Int, attemptId: Int): Option[Context] = {
    val key = (stageId, attemptId)
    val cached = cache.get(key)
    if (cached != null) return cached

    val ctx = pluginCtx
    if (ctx == null) return None

    if (pendingFetches.add(key)) {
      fetcher.execute(() => {
        try {
          cacheResult(key, fetchContext(ctx, key))
        } catch {
          case NonFatal(_) =>
            cacheResult(key, None)
        } finally {
          pendingFetches.remove(key)
        }
      })
    }

    None
  }

  private def fetchContext(ctx: PluginContext, key: (Int, Int)): Option[Context] = {
    val (stageId, attemptId) = key
    try {
      ctx.ask(TraceContextRequest(stageId, attemptId)) match {
        case resp: TraceContextResponse if resp.traceparent != null =>
          parseTraceparent(resp.traceparent)
        case _ => None
      }
    } catch {
      case NonFatal(_) => None
    }
  }

  private def cacheResult(key: (Int, Int), result: Option[Context]): Option[Context] = {
    if (cache.putIfAbsent(key, result) == null) {
      insertionOrder.add(key)
      evictIfNeeded()
    }
    cache.get(key)
  }

  private def evictIfNeeded(): Unit = {
    while (cache.size() > maxEntries) {
      val oldest = insertionOrder.poll()
      if (oldest == null) return
      cache.remove(oldest)
    }
  }

  /** Parse W3C traceparent (00-{traceId}-{spanId}-{flags}) into an OTel Context. */
  private def parseTraceparent(traceparent: String): Option[Context] = {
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

  /** Visible for testing. */
  private[spark] def clear(): Unit = {
    cache.clear()
    insertionOrder.clear()
    pendingFetches.clear()
    maxEntries = DefaultMaxEntries
    pluginCtx = null
  }

  /** Visible for testing — check if initialized. */
  private[spark] def isInitialized: Boolean = pluginCtx != null
}
