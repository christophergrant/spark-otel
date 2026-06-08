package com.databrickslabs.otel.profiler

import org.scalatest.funsuite.AnyFunSuite

class ProfilingConfigSuite extends AnyFunSuite {

  test("defaults when map is empty") {
    val config = ProfilingConfig.fromMap(Map.empty)
    assert(!config.enabled)
    assert(config.event == "wall")
    assert(config.interval == "10ms")
    assert(config.windowSeconds == 60)
    assert(config.compress)
    assert(config.maxBodyBytes == 9437184)
    assert(config.endpoint == "http://localhost:4318")
    assert(config.headers.isEmpty)
    assert(config.serviceName == "spark")
  }

  test("overrides from map") {
    val props = Map(
      "spark.otel.profiling.enabled" -> "true",
      "spark.otel.profiling.event" -> "cpu",
      "spark.otel.profiling.interval" -> "5ms",
      "spark.otel.profiling.window" -> "30",
      "spark.otel.profiling.compress" -> "false",
      "spark.otel.profiling.maxBodyBytes" -> "1000",
      "spark.otel.exporter.otlp.endpoint" -> "https://example.com",
      "spark.otel.exporter.otlp.headers" -> "Authorization=Bearer tok,X-Custom=val",
      "spark.otel.service.name" -> "my-spark"
    )
    val config = ProfilingConfig.fromMap(props)
    assert(config.enabled)
    assert(config.event == "cpu")
    assert(config.interval == "5ms")
    assert(config.windowSeconds == 30)
    assert(!config.compress)
    assert(config.maxBodyBytes == 1000)
    assert(config.endpoint == "https://example.com")
    assert(config.headers == Map("Authorization" -> "Bearer tok", "X-Custom" -> "val"))
    assert(config.serviceName == "my-spark")
  }

  test("parseHeaders with empty string") {
    assert(ProfilingConfig.parseHeaders("") == Map.empty)
  }

  test("parseHeaders with single header") {
    assert(ProfilingConfig.parseHeaders("Key=Value") == Map("Key" -> "Value"))
  }

  test("parseHeaders skips malformed entries") {
    assert(ProfilingConfig.parseHeaders("Good=Val,BadEntry,Also=OK") == Map("Good" -> "Val", "Also" -> "OK"))
  }

  test("parseHeaders trims whitespace") {
    assert(ProfilingConfig.parseHeaders(" Key = Value , Foo = Bar ") == Map("Key" -> "Value", "Foo" -> "Bar"))
  }

  test("invalid int falls back to default") {
    val props = Map("spark.otel.profiling.window" -> "not-a-number")
    val config = ProfilingConfig.fromMap(props)
    assert(config.windowSeconds == 60)
  }

  test("invalid boolean falls back to default") {
    val props = Map("spark.otel.profiling.enabled" -> "maybe")
    val config = ProfilingConfig.fromMap(props)
    assert(!config.enabled) // default is false
  }

  test("header value containing equals sign") {
    val headers = ProfilingConfig.parseHeaders("Authorization=Bearer tok=en")
    assert(headers == Map("Authorization" -> "Bearer tok=en"))
  }
}
