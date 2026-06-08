package com.databrickslabs.otel.spark.auth

/**
 * Provides dynamic auth headers for OTLP exporters.
 *
 * Called on every export batch so tokens are always fresh.
 */
trait AuthHeaderProvider {
  /** Returns auth headers (e.g. Authorization → Bearer ...). */
  def headers(): java.util.Map[String, String]

  /** Eagerly validate credentials. Throws on failure. */
  def validate(): Unit
}

object AuthHeaderProvider {
  private[auth] def normalizeWorkspaceHost(host: String): String = {
    val trimmed = Option(host).map(_.trim).getOrElse("").stripSuffix("/")
    if (trimmed.isEmpty) return trimmed

    def fromUri(uri: java.net.URI): Option[String] =
      Option(uri.getHost).map { uriHost =>
        val scheme = Option(uri.getScheme).filter(_.nonEmpty).getOrElse("https")
        val port = if (uri.getPort >= 0) s":${uri.getPort}" else ""
        s"$scheme://$uriHost$port"
      }

    def parse(candidate: String): Option[String] =
      try {
        fromUri(new java.net.URI(candidate))
      } catch {
        case _: Exception => None
      }

    parse(trimmed)
      .orElse(parse(s"https://$trimmed"))
      .getOrElse(trimmed)
  }

  /**
   * Create an auth header provider for explicit OAuth credentials.
   *
   * Use the manual OAuth client credentials flow so explicit M2M credentials behave
   * the same on JVM and Python runtimes.
   */
  def create(
      host: String,
      clientId: String,
      clientSecret: String,
      tokenUrl: Option[String],
      scopes: String
  ): AuthHeaderProvider = {
    val workspaceHost = normalizeWorkspaceHost(host)
    val url = tokenUrl.getOrElse {
      val uri = new java.net.URI(workspaceHost)
      s"${uri.getScheme}://${uri.getHost}/oidc/v1/token"
    }
    new FallbackAuthProvider(clientId, clientSecret, url, scopes)
  }
}

/**
 * Auth provider using the manual OAuth2 client credentials flow.
 */
private[auth] class FallbackAuthProvider(
    clientId: String,
    clientSecret: String,
    tokenUrl: String,
    scopes: String
) extends AuthHeaderProvider {

  private val auth = new DatabricksAuth(clientId, clientSecret, tokenUrl, scopes)

  override def headers(): java.util.Map[String, String] =
    java.util.Map.of("Authorization", s"Bearer ${auth.getToken}")

  override def validate(): Unit = auth.getToken
}
