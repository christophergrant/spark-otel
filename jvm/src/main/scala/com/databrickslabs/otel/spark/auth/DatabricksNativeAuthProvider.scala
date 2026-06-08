package com.databrickslabs.otel.spark.auth

import scala.util.control.NonFatal

/**
 * Resolve fresh Databricks-native auth headers through the Databricks Java SDK.
 *
 * This is the default auth path for Databricks runtimes when the user did not
 * explicitly provide OAuth client credentials or a bearer token.
 */
class DatabricksNativeAuthProvider(
    workspaceHost: String,
    headerSupplier: DatabricksNativeAuthProvider.HeaderSupplier = DatabricksNativeAuthProvider.SdkHeaderSupplier
) extends AuthHeaderProvider {

  private val normalizedHost = AuthHeaderProvider.normalizeWorkspaceHost(workspaceHost)

  override def headers(): java.util.Map[String, String] =
    try {
      headerSupplier.headers(normalizedHost)
    } catch {
      case e: NoClassDefFoundError =>
        throw new RuntimeException(
          "Databricks Java SDK is not available on the classpath for native authentication",
          e
        )
      case NonFatal(e) =>
        throw new RuntimeException(s"Databricks native authentication failed: ${e.getMessage}", e)
    }

  override def validate(): Unit = {
    val resolvedHeaders = headers()
    val authHeader = Option(resolvedHeaders.get("Authorization"))
      .orElse(Option(resolvedHeaders.get("authorization")))
      .map(_.trim)
      .filter(_.nonEmpty)

    if (authHeader.isEmpty) {
      throw new RuntimeException("Databricks native authentication did not produce an Authorization header")
    }
  }
}

object DatabricksNativeAuthProvider {

  trait HeaderSupplier {
    def headers(workspaceHost: String): java.util.Map[String, String]
  }

  private[auth] object SdkHeaderSupplier extends HeaderSupplier {
    override def headers(workspaceHost: String): java.util.Map[String, String] = {
      val config = new com.databricks.sdk.core.DatabricksConfig()
        .setHost(workspaceHost)
        .resolve()
      config.authenticate()
    }
  }
}
