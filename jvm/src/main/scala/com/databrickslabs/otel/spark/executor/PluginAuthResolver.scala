package com.databrickslabs.otel.spark.executor

import com.databrickslabs.otel.spark.auth.{AuthHeaderProvider, StaticTokenAuthProvider}

/** Shared auth resolution for Spark plugins. Keeps precedence aligned with OtelSetup. */
private[spark] object PluginAuthResolver {

  type OAuthFactory = (String, String, String, Option[String], String) => AuthHeaderProvider

  private val DefaultOAuthFactory: OAuthFactory =
    (endpoint, clientId, clientSecret, tokenUrl, scopes) =>
      AuthHeaderProvider.create(
        host = endpoint,
        clientId = clientId,
        clientSecret = clientSecret,
        tokenUrl = tokenUrl,
        scopes = scopes
      )

  def resolve(
      endpoint: String,
      staticToken: Option[String],
      oauthClientId: Option[String],
      oauthClientSecret: Option[String],
      oauthTokenUrl: Option[String],
      oauthScopes: String,
      context: String,
      warn: String => Unit = _ => (),
      oauthFactory: OAuthFactory = DefaultOAuthFactory
  ): Option[AuthHeaderProvider] = {
    val oauthId = oauthClientId.map(_.trim).filter(_.nonEmpty)
    val oauthSecret = oauthClientSecret.map(_.trim).filter(_.nonEmpty)

    // 1) Explicit OAuth is authoritative when configured.
    (oauthId, oauthSecret) match {
      case (Some(clientId), Some(clientSecret)) =>
        try {
          val auth = oauthFactory(endpoint, clientId, clientSecret, oauthTokenUrl, oauthScopes)
          auth.validate()
          return Some(auth)
        } catch {
          case e: Exception =>
            warn(s"$context OAuth auth failed: ${e.getMessage}")
            return None
        }
      case _ =>
    }

    // 2) Static bearer token.
    staticToken.map(_.trim).filter(_.nonEmpty).foreach { token =>
      return Some(new StaticTokenAuthProvider(token))
    }

    None
  }
}
