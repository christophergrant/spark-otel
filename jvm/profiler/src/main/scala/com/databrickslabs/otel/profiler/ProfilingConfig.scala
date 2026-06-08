package com.databrickslabs.otel.profiler

case class ProfilingConfig(
    enabled: Boolean,
    event: String,
    interval: String,
    windowSeconds: Int,
    compress: Boolean,
    maxBodyBytes: Int,
    endpoint: String,
    headers: Map[String, String],
    serviceName: String
)

object ProfilingConfig {

  def fromMap(props: Map[String, String]): ProfilingConfig = {
    ProfilingConfig(
      enabled = getBoolean(props, "spark.otel.profiling.enabled", default = false),
      event = get(props, "spark.otel.profiling.event", "wall"),
      interval = get(props, "spark.otel.profiling.interval", "10ms"),
      windowSeconds = getInt(props, "spark.otel.profiling.window", 60),
      compress = getBoolean(props, "spark.otel.profiling.compress", default = true),
      maxBodyBytes = getInt(props, "spark.otel.profiling.maxBodyBytes", 9437184),
      endpoint = get(props, "spark.otel.exporter.otlp.endpoint", "http://localhost:4318"),
      headers = parseHeaders(get(props, "spark.otel.exporter.otlp.headers", "")),
      serviceName = get(props, "spark.otel.service.name", "spark")
    )
  }

  private def get(props: Map[String, String], key: String, default: String): String =
    props.getOrElse(key, sys.props.getOrElse(key, default))

  private def getInt(props: Map[String, String], key: String, default: Int): Int =
    try {
      get(props, key, default.toString).toInt
    } catch {
      case _: NumberFormatException => default
    }

  private def getBoolean(props: Map[String, String], key: String, default: Boolean): Boolean =
    get(props, key, default.toString).toLowerCase match {
      case "true"  => true
      case "false" => false
      case _       => default
    }

  private[profiler] def parseHeaders(raw: String): Map[String, String] = {
    if (raw.isEmpty) Map.empty
    else
      raw
        .split(",")
        .flatMap { pair =>
          val idx = pair.indexOf('=')
          if (idx > 0) Some(pair.substring(0, idx).trim -> pair.substring(idx + 1).trim)
          else None
        }
        .toMap
  }
}
