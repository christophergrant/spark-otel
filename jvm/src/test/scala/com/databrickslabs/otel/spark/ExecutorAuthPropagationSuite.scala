package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.executor.ExecutorAuthPropagation
import org.apache.spark.SparkConf
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class ExecutorAuthPropagationSuite extends AnyFunSuite with Matchers {

  private def config(entries: (String, String)*): ListenerConfig = {
    val conf = new SparkConf(false)
      .set("spark.otel.exporter.otlp.endpoint", "https://workspace.cloud.databricks.com/api/2.0/otel")
      .set("spark.databricks.workspaceUrl", "workspace.cloud.databricks.com")
      .set("spark.otel.auth.client.id", "client-id")
      .set("spark.otel.auth.client.secret", "client-secret")

    entries.foreach { case (k, v) => conf.set(k, v) }
    ListenerConfig.fromSparkConf(conf)
  }

  test("workspace OTLP task debug metrics propagate explicit OAuth credentials when opt-in is enabled") {
    val cfg = config(
      "spark.otel.executor.propagate.secrets" -> "true",
      "spark.otel.debug.metrics.enabled" -> "true"
    )

    val needsDirectExport = ExecutorAuthPropagation.taskNeedsDirectExport(cfg)
    needsDirectExport shouldBe true
    ExecutorAuthPropagation.shouldPropagateOAuthCredentials(
      cfg,
      workspaceOtlpEndpoint = true,
      needsDirectExport = needsDirectExport
    ) shouldBe true
  }

  test("workspace OTLP driver_rpc spans-only path does not propagate OAuth credentials unnecessarily") {
    val cfg = config(
      "spark.otel.executor.propagate.secrets" -> "true",
      "spark.otel.executor.transport" -> "driver_rpc",
      "spark.otel.debug.metrics.enabled" -> "false"
    )

    val needsDirectExport = ExecutorAuthPropagation.taskNeedsDirectExport(cfg)
    needsDirectExport shouldBe false
    ExecutorAuthPropagation.shouldPropagateOAuthCredentials(
      cfg,
      workspaceOtlpEndpoint = true,
      needsDirectExport = needsDirectExport
    ) shouldBe false
  }

  test("workspace OTLP direct executor export still warns when explicit creds are not propagated") {
    val cfg = config(
      "spark.otel.executor.propagate.secrets" -> "false",
      "spark.otel.debug.metrics.enabled" -> "true"
    )

    ExecutorAuthPropagation.needsPropagatedSecrets(
      cfg,
      needsDirectExport = ExecutorAuthPropagation.taskNeedsDirectExport(cfg)
    ) shouldBe true
  }

  test("log forwarding direct export propagates OAuth credentials on workspace OTLP when opt-in is enabled") {
    val cfg = config(
      "spark.otel.executor.propagate.secrets" -> "true",
      "spark.otel.log.forwarding.enabled" -> "true"
    )

    ExecutorAuthPropagation.shouldPropagateOAuthCredentials(
      cfg,
      workspaceOtlpEndpoint = true,
      needsDirectExport = true
    ) shouldBe true
  }
}
