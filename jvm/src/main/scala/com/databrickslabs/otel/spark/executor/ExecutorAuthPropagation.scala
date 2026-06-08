package com.databrickslabs.otel.spark.executor

import com.databrickslabs.otel.spark.{ExporterConnector, ListenerConfig}

import scala.jdk.CollectionConverters._

private[spark] object ExecutorAuthPropagation {

  private val SensitiveKeys = Set("authtoken", "authclientsecret")

  /** Redact sensitive keys in plugin extraConf for debug logging. */
  def redactSensitive(extraConf: java.util.Map[String, String]): Map[String, String] =
    extraConf.asScala.toMap.map { case (k, v) =>
      if (SensitiveKeys.contains(k.toLowerCase)) k -> "[REDACTED]" else k -> v
    }

  def hasExplicitOAuthCredentials(config: ListenerConfig): Boolean =
    config.authClientId.exists(_.trim.nonEmpty) && config.authClientSecret.exists(_.trim.nonEmpty)

  def hasExplicitCredentials(config: ListenerConfig): Boolean =
    config.authToken.exists(_.trim.nonEmpty) || hasExplicitOAuthCredentials(config)

  def taskNeedsDirectExport(config: ListenerConfig): Boolean =
    config.executorTransport != "driver_rpc" || config.debugMetricsEnabled

  def shouldPropagateOAuthCredentials(
      config: ListenerConfig,
      workspaceOtlpEndpoint: Boolean,
      needsDirectExport: Boolean
  ): Boolean =
    config.executorSecretPropagationEnabled &&
      hasExplicitOAuthCredentials(config) &&
      (config.exporterConnector == ExporterConnector.StreamingGrpc || needsDirectExport || !workspaceOtlpEndpoint)

  def needsPropagatedSecrets(config: ListenerConfig, needsDirectExport: Boolean): Boolean =
    hasExplicitCredentials(config) &&
      (config.exporterConnector == ExporterConnector.StreamingGrpc || needsDirectExport)

  /** Warn or fail if executor auth secrets are needed but propagation is disabled. */
  def warnOrFailOnSecretPropagation(
      config: ListenerConfig,
      needsDirectExport: Boolean,
      context: String,
      warn: String => Unit
  ): Unit = {
    if (config.exporterConnector == ExporterConnector.StreamingGrpc) {
      if (needsDirectExport && !config.executorSecretPropagationEnabled) {
        val msg =
          s"Executor $context streaming_grpc export requires spark.otel.auth.client.id/client.secret to be " +
            "propagated, but spark.otel.executor.propagate.secrets=false. Executor authentication will fail."
        if (config.authFailFast) throw new RuntimeException(msg)
        warn(msg)
      }
      return
    }
    if (needsPropagatedSecrets(config, needsDirectExport) && !config.executorSecretPropagationEnabled) {
      val msg =
        s"Executor $context OTLP export has explicit credentials configured, but " +
          "spark.otel.executor.propagate.secrets=false. Executor authentication may fail."
      if (config.authFailFast) throw new RuntimeException(msg)
      warn(msg)
    }
  }
}
