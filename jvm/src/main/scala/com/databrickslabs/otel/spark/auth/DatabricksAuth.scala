package com.databrickslabs.otel.spark.auth

import com.google.gson.{JsonElement, JsonParser}

import java.util.Base64
import java.net.URI
import java.net.URLEncoder
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.Duration

/**
 * Fallback OAuth2 client credentials flow for environments where the Databricks SDK
 * is not on the classpath (e.g. OSS Spark with a standalone OTLP endpoint).
 *
 * Caches the token and refreshes it 60 seconds before expiry. Thread-safe.
 * On Databricks clusters, [[AuthHeaderProvider]] uses the SDK instead of this class.
 */
class DatabricksAuth(clientId: String, clientSecret: String, tokenUrl: String, scopes: String) {

  private val httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()

  @volatile private var cachedToken: String = _
  @volatile private var tokenExpiry: Long = 0L
  private val refreshing = new java.util.concurrent.atomic.AtomicBoolean(false)

  def getToken: String = {
    val now = System.currentTimeMillis()
    val token = cachedToken
    val expiry = tokenExpiry

    // Token is valid and not near expiry — fast path, no lock
    if (token != null && now < expiry - 60000) return token

    // Token exists but is in the refresh window — try to refresh without blocking others
    if (token != null && now < expiry) {
      if (refreshing.compareAndSet(false, true)) {
        try { refreshToken() } finally { refreshing.set(false) }
      }
      // Return current (still valid) token whether we refreshed or another thread is refreshing
      return cachedToken
    }

    // Token is expired or missing — must block to get a valid one
    synchronized {
      if (cachedToken != null && System.currentTimeMillis() < tokenExpiry - 60000) {
        cachedToken
      } else {
        refreshToken()
        cachedToken
      }
    }
  }

  private def refreshToken(): Unit = {
    val body = Seq(
      "grant_type" -> "client_credentials",
      "scope" -> scopes
    ).map { case (k, v) => s"${enc(k)}=${enc(v)}" }.mkString("&")
    val credentials =
      Base64.getEncoder.encodeToString(s"$clientId:$clientSecret".getBytes(StandardCharsets.UTF_8))

    val request = HttpRequest
      .newBuilder()
      .uri(URI.create(tokenUrl))
      .header("Content-Type", "application/x-www-form-urlencoded")
      .header("Authorization", s"Basic $credentials")
      .POST(HttpRequest.BodyPublishers.ofString(body))
      .timeout(Duration.ofSeconds(15))
      .build()

    val response =
      try {
        httpClient.send(request, HttpResponse.BodyHandlers.ofString())
      } catch {
        case e: Exception =>
          throw new RuntimeException(s"OAuth token request to $tokenUrl failed: ${e.getMessage}", e)
      }
    if (response.statusCode() != 200) {
      // Truncate response body to avoid leaking sensitive error details from the OAuth provider.
      val body = Option(response.body()).map(b => if (b.length > 512) b.take(512) + "..." else b).getOrElse("")
      throw new RuntimeException(
        s"OAuth token request to $tokenUrl failed (HTTP ${response.statusCode()}): $body"
      )
    }

    val json = response.body()
    val (token, expiresIn) = parseOAuthResponse(json)
    cachedToken = token
    tokenExpiry = System.currentTimeMillis() + (expiresIn * 1000)
  }

  private def enc(s: String): String = URLEncoder.encode(s, StandardCharsets.UTF_8)

  private def parseOAuthResponse(json: String): (String, Long) = {
    val root = try {
      JsonParser.parseString(json).getAsJsonObject
    } catch {
      case e: Exception =>
        throw new RuntimeException(s"Invalid OAuth response JSON from $tokenUrl: ${e.getMessage}", e)
    }

    val accessTokenElem = root.get("access_token")
    val token =
      if (accessTokenElem != null && accessTokenElem.isJsonPrimitive && accessTokenElem.getAsJsonPrimitive.isString
          && accessTokenElem.getAsString.nonEmpty) {
        accessTokenElem.getAsString
      } else {
        throw new RuntimeException(s"Missing or invalid 'access_token' in OAuth response from $tokenUrl")
      }

    val expiresIn = Option(root.get("expires_in")).map(parseLongField(_, "expires_in")).getOrElse(3600L)
    (token, expiresIn)
  }

  private def parseLongField(elem: JsonElement, key: String): Long = {
    if (elem == null || !elem.isJsonPrimitive) {
      throw new RuntimeException(s"Invalid '$key' in OAuth response from $tokenUrl")
    }
    val primitive = elem.getAsJsonPrimitive
    try {
      if (primitive.isNumber) primitive.getAsLong
      else if (primitive.isString) primitive.getAsString.toLong
      else throw new RuntimeException(s"Invalid '$key' in OAuth response from $tokenUrl")
    } catch {
      case e: Exception =>
        throw new RuntimeException(s"Invalid '$key' in OAuth response from $tokenUrl: ${e.getMessage}", e)
    }
  }
}
