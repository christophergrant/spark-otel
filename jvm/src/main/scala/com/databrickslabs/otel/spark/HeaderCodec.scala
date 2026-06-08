package com.databrickslabs.otel.spark

/** Shared encoder/decoder for OTLP-style comma-separated headers (`k=v,k2=v2`). */
object HeaderCodec {

  def parse(raw: String): Map[String, String] = {
    if (raw == null || raw.trim.isEmpty) Map.empty
    else {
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

  def encode(headers: Map[String, String]): String = {
    if (headers == null || headers.isEmpty) ""
    else headers.map { case (k, v) => s"$k=$v" }.mkString(",")
  }
}
