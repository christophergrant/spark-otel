package com.databrickslabs.otel.profiler

import java.io.ByteArrayInputStream
import java.util.Base64
import java.util.zip.GZIPInputStream
import org.scalatest.funsuite.AnyFunSuite

class ProfileEmitterSuite extends AnyFunSuite {

  private val defaultConfig = ProfilingConfig(
    enabled = true,
    event = "wall",
    interval = "10ms",
    windowSeconds = 60,
    compress = true,
    maxBodyBytes = 9437184,
    endpoint = "http://localhost:4318",
    headers = Map.empty,
    serviceName = "spark"
  )

  private def emitter(config: ProfilingConfig = defaultConfig) =
    new ProfileEmitter(config, "driver", "app-123", "my-app", "host1")

  test("gzipBase64 roundtrip") {
    val e = emitter()
    val input = "foo;bar 100\nbaz;qux 200\n"
    val encoded = e.gzipBase64(input)
    val decoded = gunzipBase64(encoded)
    assert(decoded == input)
  }

  test("chunkProfile single chunk when small") {
    val e = emitter()
    val collapsed = "foo;bar 100\nbaz;qux 200"
    val chunks = e.chunkProfile(collapsed, compress = true, maxBodyBytes = 9437184)
    assert(chunks.size == 1)
    assert(chunks.head._2) // compressed
    val decoded = gunzipBase64(chunks.head._1)
    assert(decoded == collapsed)
  }

  test("chunkProfile splits when exceeding maxBodyBytes") {
    val e = emitter()
    // Create content that will exceed 100 bytes when base64-encoded
    val lines = (1 to 100).map(i => s"com.example.Class$i.method$i 100")
    val collapsed = lines.mkString("\n")
    val chunks = e.chunkProfile(collapsed, compress = false, maxBodyBytes = 200)
    assert(chunks.size > 1)
    // Verify each chunk is within budget
    chunks.foreach { case (encoded, _) =>
      assert(encoded.length <= 200, s"chunk size ${encoded.length} exceeds 200")
    }
    // Verify all content preserved by reassembling
    val reassembled = chunks.map { case (encoded, _) =>
      new String(Base64.getDecoder.decode(encoded), "UTF-8")
    }.mkString("\n")
    assert(reassembled == collapsed)
  }

  test("chunkProfile uncompressed single chunk") {
    val e = emitter()
    val collapsed = "a;b 1"
    val chunks = e.chunkProfile(collapsed, compress = false, maxBodyBytes = 9437184)
    assert(chunks.size == 1)
    assert(!chunks.head._2) // not compressed
    val decoded = new String(Base64.getDecoder.decode(chunks.head._1), "UTF-8")
    assert(decoded == collapsed)
  }

  test("buildOtlpLogsJson has valid structure") {
    val e = emitter()
    val json = e.buildOtlpLogsJson(
      body = "dGVzdA==",
      event = "wall",
      compressed = true,
      samples = 42,
      windowStartMs = 1000L,
      windowEndMs = 2000L,
      chunkIndex = 0,
      chunkTotal = 1
    )
    assert(json.contains("\"resourceLogs\""))
    assert(json.contains("\"service.name\""))
    assert(json.contains("\"spark\""))
    assert(json.contains("\"com.databrickslabs.otel.profiler\""))
    assert(json.contains("\"dGVzdA==\""))
    assert(json.contains("\"profiler.event\""))
    assert(json.contains("\"wall\""))
    assert(json.contains("\"profiler.format\""))
    assert(json.contains("\"collapsed\""))
    assert(json.contains("\"profiler.compressed\""))
    assert(json.contains("\"profiler.samples\""))
    assert(json.contains("\"42\""))
    assert(json.contains("\"profiler.chunk.index\""))
    assert(json.contains("\"profiler.chunk.total\""))
    assert(json.contains("\"spark.executor.id\""))
    assert(json.contains("\"driver\""))
    assert(json.contains("\"spark.app.id\""))
    assert(json.contains("\"app-123\""))
    assert(json.contains("\"host.name\""))
    assert(json.contains("\"host1\""))
    assert(json.contains("\"timeUnixNano\""))
    assert(json.contains("\"2000000000\"")) // 2000ms * 1_000_000
  }

  test("escapeJson handles special characters") {
    val e = emitter()
    assert(e.escapeJson("hello") == "hello")
    assert(e.escapeJson("a\"b") == "a\\\"b")
    assert(e.escapeJson("a\\b") == "a\\\\b")
    assert(e.escapeJson("a\nb") == "a\\nb")
    assert(e.escapeJson("a\rb") == "a\\rb")
    assert(e.escapeJson("a\tb") == "a\\tb")
  }

  test("escapeJson handles control characters") {
    val e = emitter()
    val result = e.escapeJson("a\u0001b")
    assert(result == "a\\u0001b")
  }

  test("buildOtlpLogsJson includes spark.app.name") {
    val e = emitter()
    val json = e.buildOtlpLogsJson(
      body = "x",
      event = "wall",
      compressed = false,
      samples = 1,
      windowStartMs = 0,
      windowEndMs = 0,
      chunkIndex = 0,
      chunkTotal = 1
    )
    assert(json.contains("\"spark.app.name\""))
    assert(json.contains("\"my-app\""))
  }

  private def gunzipBase64(encoded: String): String = {
    val compressed = Base64.getDecoder.decode(encoded)
    val gis = new GZIPInputStream(new ByteArrayInputStream(compressed))
    try {
      new String(gis.readAllBytes(), "UTF-8")
    } finally {
      gis.close()
    }
  }
}
