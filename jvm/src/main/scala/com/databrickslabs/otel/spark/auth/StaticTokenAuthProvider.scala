package com.databrickslabs.otel.spark.auth

/**
 * Simple bearer token auth provider for OSS Spark users.
 *
 * Wraps a static token (e.g. from `spark.otel.auth.token`) and returns it
 * as a Bearer Authorization header on every export batch.
 */
class StaticTokenAuthProvider(rawToken: String) extends AuthHeaderProvider {

  private val token: String = if (rawToken != null) rawToken.trim else ""

  override def headers(): java.util.Map[String, String] =
    java.util.Map.of("Authorization", s"Bearer $token")

  override def validate(): Unit = {
    if (token.isEmpty)
      throw new IllegalArgumentException("Static auth token is null or empty")
  }
}
