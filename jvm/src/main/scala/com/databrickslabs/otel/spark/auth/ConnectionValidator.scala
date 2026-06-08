package com.databrickslabs.otel.spark.auth

import com.databrickslabs.otel.spark.{ExporterConfigKeys, ExporterConnector, ListenerConfig, OtelExporterFactory}

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration

import org.apache.spark.internal.Logging

/**
 * Validates OTLP endpoint connectivity and authentication before the Spark session proceeds.
 *
 * When `spark.otel.connection.validate=true`, this runs during listener construction.
 * Failure throws a RuntimeException which prevents the SparkContext from starting.
 */
object ConnectionValidator extends Logging {

  // Reuse a single client across validations; avoids repeatedly creating connection pools.
  private val SharedHttpClient = HttpClient.newBuilder()
    .version(HttpClient.Version.HTTP_2)
    .connectTimeout(Duration.ofSeconds(10))
    .build()

  def validate(config: ListenerConfig, authProvider: Option[AuthHeaderProvider] = None): Unit = {
    if (config.exporterConnector == ExporterConnector.StreamingGrpc) {
      validateStreamingConnector(config)
      return
    }

    // Step 1: Resolve auth header (provider -> static token -> OAuth)
    val providerHeader = authProvider.flatMap(providerAuthorization)
    val fallbackHeader: Option[String] =
      config.authToken.map(t => s"Bearer $t")
        .orElse {
          for {
            clientId <- config.authClientId
            clientSecret <- config.authClientSecret
          } yield {
            val tokenUrl = config.authTokenUrl.getOrElse {
              val uri = new URI(config.endpoint)
              s"${uri.getScheme}://${uri.getHost}/oidc/v1/token"
            }
            val auth = new DatabricksAuth(clientId, clientSecret, tokenUrl, config.authScopes)
            s"Bearer ${auth.getToken}"
          }
        }
    val authHeader = providerHeader.orElse(fallbackHeader)

    // Step 2: Probe the OTLP endpoint
    if (config.protocol == "grpc") {
      probeGrpcEndpoint(config.endpoint, authHeader, config.headers, SharedHttpClient)
    } else {
      probeHttpEndpoint(
        config.endpoint,
        authHeader,
        config.headers,
        config.databricksTracesTable,
        SharedHttpClient
      )
    }
  }

  private def validateStreamingConnector(config: ListenerConfig): Unit = {
    if (config.authToken.exists(_.nonEmpty) && (config.authClientId.isEmpty || config.authClientSecret.isEmpty)) {
      throw new RuntimeException(
        s"${ExporterConnector.StreamingGrpc.configValue} does not support spark.otel.auth.token. " +
          "Set spark.otel.auth.client.id and spark.otel.auth.client.secret."
      )
    }

    val serverEndpoint = config.zerobusServerEndpoint.getOrElse {
      throw new RuntimeException(
        s"${ExporterConfigKeys.ZerobusServerEndpoint} is required when ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }
    val workspaceEndpoint = config.zerobusWorkspaceEndpoint
      .orElse(OtelExporterFactory.deriveWorkspaceEndpoint(config.endpoint))
      .getOrElse {
        throw new RuntimeException(
          s"${ExporterConfigKeys.ZerobusWorkspaceEndpoint} is required, or spark.otel.exporter.otlp.endpoint must end with /api/2.0/otel, " +
            s"when ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
        )
      }

    if (config.authClientId.isEmpty || config.authClientSecret.isEmpty) {
      throw new RuntimeException(
        s"spark.otel.auth.client.id and spark.otel.auth.client.secret are required when ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }

    if (config.tracesEnabled && config.databricksTracesTable.isEmpty) {
      throw new RuntimeException(
        s"spark.otel.databricks.traces.table is required when traces are enabled and ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }
    if (config.logsEnabled && config.databricksLogsTable.isEmpty) {
      throw new RuntimeException(
        s"spark.otel.databricks.logs.table is required when logs are enabled and ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }
    if (config.metricsEnabled && config.databricksMetricsTable.isEmpty) {
      throw new RuntimeException(
        s"spark.otel.databricks.metrics.table is required when metrics are enabled and ${ExporterConfigKeys.Connector}=${ExporterConnector.StreamingGrpc.configValue}"
      )
    }

    try {
      new URI(serverEndpoint)
      new URI(workspaceEndpoint)
    } catch {
      case e: Exception =>
        throw new RuntimeException(
          s"Streaming exporter configuration is invalid: ${e.getMessage}",
          e
        )
    }
  }

  private def providerAuthorization(provider: AuthHeaderProvider): Option[String] = {
    try {
      Option(provider.headers().get("Authorization"))
    } catch {
      case e: Exception =>
        logWarning(
          s"Auth provider failed during OTLP validation; falling back to other auth methods: ${e.getMessage}"
        )
        None
    }
  }

  /** gRPC probe: HTTP/2 POST with gRPC content-type to verify connectivity and auth. */
  private def probeGrpcEndpoint(
      endpoint: String,
      authHeader: Option[String],
      extraHeaders: Map[String, String],
      httpClient: HttpClient
  ): Unit = {
    // gRPC-over-HTTP/2 uses the base endpoint; the service path is /opentelemetry.proto.collector.trace.v1.TraceService/Export
    val base = endpoint.stripSuffix("/")
    val url = s"$base/opentelemetry.proto.collector.trace.v1.TraceService/Export"

    val builder = HttpRequest
      .newBuilder()
      .uri(URI.create(url))
      .header("Content-Type", "application/grpc")
      .POST(HttpRequest.BodyPublishers.ofByteArray(Array.empty))
      .timeout(Duration.ofSeconds(15))

    authHeader.foreach(h => builder.header("Authorization", h))
    extraHeaders.foreach { case (k, v) => builder.header(k, v) }

    val response =
      try {
        httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString())
      } catch {
        case e: Exception =>
          throw new RuntimeException(
            s"OTLP gRPC connection validation failed — could not reach $base: ${e.getMessage}",
            e
          )
      }

    response.statusCode() match {
      case 200 | 400 => // OK — endpoint exists (gRPC uses HTTP 200 with grpc-status trailers; 400 = bad payload but reachable)
      case 401 | 403 =>
        throw new RuntimeException(
          s"OTLP gRPC authentication failed (HTTP ${response.statusCode()}). " +
            "Check spark.otel.auth.client.id / client.secret. " +
            s"Response: ${response.body()}"
        )
      case 404 =>
        throw new RuntimeException(
          s"OTLP gRPC endpoint not found (HTTP 404). " +
            s"Verify the endpoint URL is correct: $base"
        )
      case code if code >= 500 =>
        // Transient server error — warn but don't fail startup
        logWarning(
          s"OTLP gRPC endpoint returned $code (transient). Proceeding with initialization. " +
            s"Response: ${response.body()}"
        )
      case code =>
        throw new RuntimeException(
          s"OTLP gRPC endpoint validation failed (HTTP $code): ${response.body()}"
        )
    }
  }

  private def probeHttpEndpoint(
      endpoint: String,
      authHeader: Option[String],
      extraHeaders: Map[String, String],
      tracesTable: Option[String],
      httpClient: HttpClient
  ): Unit = {
    val url = if (endpoint.endsWith("/")) endpoint + "v1/traces" else endpoint + "/v1/traces"

    val builder = HttpRequest
      .newBuilder()
      .uri(URI.create(url))
      .header("Content-Type", "application/x-protobuf")
      .POST(HttpRequest.BodyPublishers.ofByteArray(Array.empty))
      .timeout(Duration.ofSeconds(15))

    authHeader.foreach(h => builder.header("Authorization", h))
    extraHeaders.foreach { case (k, v) => builder.header(k, v) }
    tracesTable.foreach(t => builder.header("X-Databricks-UC-Table-Name", t))

    val response =
      try {
        httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString())
      } catch {
        case e: Exception =>
          throw new RuntimeException(
            s"OTLP connection validation failed — could not reach $url: ${e.getMessage}",
            e
          )
      }

    response.statusCode() match {
      case code if code >= 200 && code < 300 => // OK
      case 400 => // Bad request = auth succeeded, empty payload rejected. Connection is valid.
      case 401 | 403 =>
        throw new RuntimeException(
          s"OTLP authentication failed (HTTP ${response.statusCode()}). " +
            "Check spark.otel.auth.client.id / client.secret. " +
            s"Response: ${response.body()}"
        )
      case code if code >= 500 =>
        logWarning(
          s"OTLP HTTP endpoint returned $code (transient). Proceeding with initialization. " +
            s"Response: ${response.body()}"
        )
      case code =>
        throw new RuntimeException(
          s"OTLP endpoint validation failed (HTTP $code): ${response.body()}"
        )
    }
  }
}
