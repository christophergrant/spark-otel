package com.databrickslabs.otel.profiler

import java.io.ByteArrayOutputStream
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.Base64
import java.util.zip.GZIPOutputStream

class ProfileEmitter(
    config: ProfilingConfig,
    executorId: String,
    appId: String,
    appName: String,
    hostName: String
) {
  private val client: HttpClient = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(10))
    .build()

  private val logsUrl: String = {
    val base = config.endpoint.stripSuffix("/")
    s"$base/v1/logs"
  }

  def emit(snapshot: ProfileSnapshot, windowStartMs: Long, windowEndMs: Long): Unit = {
    val chunks = chunkProfile(snapshot.collapsed, config.compress, config.maxBodyBytes)
    val total = chunks.size
    chunks.zipWithIndex.foreach { case ((encoded, compressed), idx) =>
      val json = buildOtlpLogsJson(
        body = encoded,
        event = config.event,
        compressed = compressed,
        samples = snapshot.samples,
        windowStartMs = windowStartMs,
        windowEndMs = windowEndMs,
        chunkIndex = idx,
        chunkTotal = total
      )
      post(json)
    }
  }

  private[profiler] def chunkProfile(
      collapsed: String,
      compress: Boolean,
      maxBodyBytes: Int
  ): Seq[(String, Boolean)] = {
    val encoded = if (compress) gzipBase64(collapsed) else Base64.getEncoder.encodeToString(collapsed.getBytes("UTF-8"))
    if (encoded.length <= maxBodyBytes) {
      Seq((encoded, compress))
    } else {
      val lines = collapsed.split("\n")
      splitIntoChunks(lines, compress, maxBodyBytes)
    }
  }

  private def splitIntoChunks(
      lines: Array[String],
      compress: Boolean,
      maxBodyBytes: Int
  ): Seq[(String, Boolean)] = {
    val chunks = Seq.newBuilder[(String, Boolean)]
    var start = 0
    while (start < lines.length) {
      val end = findMaxEnd(lines, start, compress, maxBodyBytes)
      val chunk = lines.slice(start, end).mkString("\n")
      val encoded = if (compress) gzipBase64(chunk) else Base64.getEncoder.encodeToString(chunk.getBytes("UTF-8"))
      chunks += ((encoded, compress))
      start = end
    }
    chunks.result()
  }

  private def findMaxEnd(
      lines: Array[String],
      start: Int,
      compress: Boolean,
      maxBodyBytes: Int
  ): Int = {
    var lo = start + 1
    var hi = lines.length
    var best = start + 1
    while (lo <= hi) {
      val mid = lo + (hi - lo) / 2
      val chunk = lines.slice(start, mid).mkString("\n")
      val encoded = if (compress) gzipBase64(chunk) else Base64.getEncoder.encodeToString(chunk.getBytes("UTF-8"))
      if (encoded.length <= maxBodyBytes) {
        best = mid
        lo = mid + 1
      } else {
        hi = mid - 1
      }
    }
    best
  }

  private[profiler] def gzipBase64(input: String): String = {
    val baos = new ByteArrayOutputStream()
    val gzip = new GZIPOutputStream(baos)
    try {
      gzip.write(input.getBytes("UTF-8"))
      gzip.finish()
    } finally {
      gzip.close()
    }
    Base64.getEncoder.encodeToString(baos.toByteArray)
  }

  private[profiler] def buildOtlpLogsJson(
      body: String,
      event: String,
      compressed: Boolean,
      samples: Long,
      windowStartMs: Long,
      windowEndMs: Long,
      chunkIndex: Int,
      chunkTotal: Int
  ): String = {
    val timeNanos = windowEndMs * 1000000L
    val attrs = Seq(
      kvString("profiler.event", event),
      kvString("profiler.format", "collapsed"),
      kvBool("profiler.compressed", compressed),
      kvInt("profiler.samples", samples),
      kvInt("profiler.window.start_ms", windowStartMs),
      kvInt("profiler.window.end_ms", windowEndMs),
      kvInt("profiler.chunk.index", chunkIndex),
      kvInt("profiler.chunk.total", chunkTotal),
      kvString("spark.executor.id", executorId),
      kvString("spark.app.id", appId),
      kvString("spark.app.name", appName),
      kvString("host.name", hostName)
    ).mkString(",")

    val resourceAttrs = kvString("service.name", config.serviceName)

    s"""{
       |  "resourceLogs": [{
       |    "resource": { "attributes": [$resourceAttrs] },
       |    "scopeLogs": [{
       |      "scope": { "name": "com.databrickslabs.otel.profiler" },
       |      "logRecords": [{
       |        "timeUnixNano": "$timeNanos",
       |        "body": { "stringValue": "${escapeJson(body)}" },
       |        "attributes": [$attrs]
       |      }]
       |    }]
       |  }]
       |}""".stripMargin
  }

  private def post(json: String): Unit = {
    try {
      val builder = HttpRequest.newBuilder()
        .uri(URI.create(logsUrl))
        .timeout(Duration.ofSeconds(30))
        .header("Content-Type", "application/json")
      config.headers.foreach { case (k, v) => builder.header(k, v) }
      val request = builder.POST(HttpRequest.BodyPublishers.ofString(json)).build()
      val response = client.send(request, HttpResponse.BodyHandlers.ofString())
      if (response.statusCode() >= 400) {
        System.err.println(s"[pyspark_otel-profiler] POST $logsUrl returned ${response.statusCode()}: ${response.body()}")
      }
    } catch {
      case e: Exception =>
        System.err.println(s"[pyspark_otel-profiler] POST $logsUrl failed: ${e.getMessage}")
    }
  }

  private def kvString(key: String, value: String): String =
    s"""{"key":"${escapeJson(key)}","value":{"stringValue":"${escapeJson(value)}"}}"""

  private def kvBool(key: String, value: Boolean): String =
    s"""{"key":"${escapeJson(key)}","value":{"boolValue":$value}}"""

  private def kvInt(key: String, value: Long): String =
    s"""{"key":"${escapeJson(key)}","value":{"intValue":"$value"}}"""

  private[profiler] def escapeJson(s: String): String = {
    val sb = new StringBuilder(s.length)
    var i = 0
    while (i < s.length) {
      s.charAt(i) match {
        case '"'  => sb.append("\\\"")
        case '\\' => sb.append("\\\\")
        case '\n' => sb.append("\\n")
        case '\r' => sb.append("\\r")
        case '\t' => sb.append("\\t")
        case c if c < 0x20 => sb.append(f"\\u${c.toInt}%04x")
        case c    => sb.append(c)
      }
      i += 1
    }
    sb.toString()
  }
}
