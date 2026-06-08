package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.databricks.DatabricksDetector
import io.opentelemetry.api.common.Attributes
import org.apache.spark.SparkConf
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class DatabricksDetectorSuite extends AnyFunSuite with Matchers {

  private val Tags = "spark.databricks.clusterUsageTags."

  // --- isDatabricks ---

  test("isDatabricks returns true when workspaceUrl is set") {
    val conf = new SparkConf(false).set("spark.databricks.workspaceUrl", "mycompany.cloud.databricks.com")
    DatabricksDetector.isDatabricks(conf) shouldBe true
  }

  test("isDatabricks returns false for plain SparkConf") {
    val conf = new SparkConf(false)
    DatabricksDetector.isDatabricks(conf) shouldBe false
  }

  // --- resolveEndpoint ---

  test("resolveEndpoint returns OTLP URL from workspace URL") {
    val conf = new SparkConf(false).set("spark.databricks.workspaceUrl", "mycompany.cloud.databricks.com")
    DatabricksDetector.resolveEndpoint(conf) shouldBe Some("https://mycompany.cloud.databricks.com/api/2.0/otel")
  }

  test("resolveWorkspaceHost normalizes scheme and path") {
    val conf = new SparkConf(false).set("spark.databricks.workspaceUrl", "https://mycompany.cloud.databricks.com/workspace")
    DatabricksDetector.resolveWorkspaceHost(conf) shouldBe Some("mycompany.cloud.databricks.com")
  }

  test("resolveEndpoint returns None for non-Databricks conf") {
    val conf = new SparkConf(false)
    DatabricksDetector.resolveEndpoint(conf) shouldBe None
  }

  test("isWorkspaceEndpoint matches OTLP endpoint host against workspace host") {
    DatabricksDetector.isWorkspaceEndpoint(
      "https://mycompany.cloud.databricks.com",
      "https://mycompany.cloud.databricks.com/api/2.0/otel"
    ) shouldBe true
    DatabricksDetector.isWorkspaceEndpoint(
      "other.cloud.databricks.com",
      "https://mycompany.cloud.databricks.com/api/2.0/otel"
    ) shouldBe false
  }

  test("isWorkspaceOtlpEndpoint detects Databricks OTLP path") {
    DatabricksDetector.isWorkspaceOtlpEndpoint("https://mycompany.cloud.databricks.com/api/2.0/otel") shouldBe true
    DatabricksDetector.isWorkspaceOtlpEndpoint("https://mycompany.cloud.databricks.com/api/2.0/preview/scim") shouldBe false
  }

  // --- detectComputeType ---

  test("detectComputeType: JOB → job_cluster") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "JOB")
    DatabricksDetector.detectComputeType(conf) shouldBe "job_cluster"
  }

  test("detectComputeType: PIPELINE → dlt_pipeline") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "PIPELINE")
    DatabricksDetector.detectComputeType(conf) shouldBe "dlt_pipeline"
  }

  test("detectComputeType: SERVERLESS → serverless") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "SERVERLESS")
    DatabricksDetector.detectComputeType(conf) shouldBe "serverless"
  }

  test("detectComputeType: pipelines.id takes precedence") {
    val conf = new SparkConf(false)
      .set("pipelines.id", "abc-123")
      .set(Tags + "clusterSource", "JOB")
    DatabricksDetector.detectComputeType(conf) shouldBe "dlt_pipeline"
  }

  test("detectComputeType: UI → interactive") {
    val conf = new SparkConf(false).set(Tags + "clusterSource", "UI")
    DatabricksDetector.detectComputeType(conf) shouldBe "interactive"
  }

  test("detectComputeType: empty conf → unknown") {
    DatabricksDetector.detectComputeType(new SparkConf(false)) shouldBe "unknown"
  }

  test("detectComputeType: no clusterSource but jobId present → job_cluster") {
    val conf = new SparkConf(false).set(Tags + "jobId", "185210384266982")
    DatabricksDetector.detectComputeType(conf) shouldBe "job_cluster"
  }

  // --- addResourceAttributes ---

  test("addResourceAttributes adds Databricks attributes from usage tags") {
    val conf = new SparkConf(false)
      .set(Tags + "orgId", "12345")
      .set(Tags + "clusterId", "abc-def")
      .set(Tags + "clusterSource", "JOB")
      .set("spark.databricks.workspaceUrl", "ws.databricks.com")

    val builder = Attributes.builder()
    DatabricksDetector.addResourceAttributes(conf, builder)
    val attrs = builder.build()

    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.workspace.id")) shouldBe "12345"
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.cluster.id")) shouldBe "abc-def"
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.compute.type")) shouldBe "job_cluster"
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.workspace.url")) shouldBe "ws.databricks.com"
  }

  test("addResourceAttributes includes job run id and task run id from usage tags") {
    val conf = new SparkConf(false)
      .set(Tags + "orgId", "12345")
      .set(Tags + "clusterId", "abc-def")
      .set(Tags + "jobRunId", "987654321")
      .set(Tags + "taskRunId", "111222333")
      .set(Tags + "taskKey", "serverless_standard")
      .set("spark.databricks.workspaceUrl", "ws.databricks.com")

    val builder = Attributes.builder()
    DatabricksDetector.addResourceAttributes(conf, builder)
    val attrs = builder.build()

    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.run.id")) shouldBe "987654321"
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.run.task.id")) shouldBe "111222333"
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.task.key")) shouldBe "serverless_standard"
  }

  test("addResourceAttributes falls back to clusterName for job run id when explicit keys are missing") {
    val conf = new SparkConf(false)
      .set(Tags + "orgId", "12345")
      .set(Tags + "clusterId", "abc-def")
      .set(Tags + "jobId", "388103967174108")
      .set(Tags + "clusterName", "job-388103967174108-run-468584155497532")
      .set("spark.databricks.workspaceUrl", "ws.databricks.com")

    val builder = Attributes.builder()
    DatabricksDetector.addResourceAttributes(conf, builder)
    val attrs = builder.build()

    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.run.id")) shouldBe "468584155497532"
    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.run.task.id")) shouldBe null
  }

  test("addResourceAttributes falls back to runName for task key") {
    val conf = new SparkConf(false)
      .set(Tags + "orgId", "12345")
      .set(Tags + "clusterId", "abc-def")
      .set(Tags + "runName", "classic_kitchen_sink")
      .set("spark.databricks.workspaceUrl", "ws.databricks.com")

    val builder = Attributes.builder()
    DatabricksDetector.addResourceAttributes(conf, builder)
    val attrs = builder.build()

    attrs.get(io.opentelemetry.api.common.AttributeKey.stringKey("databricks.job.task.key")) shouldBe "classic_kitchen_sink"
  }

  test("addResourceAttributes is no-op for non-Databricks conf") {
    val builder = Attributes.builder()
    DatabricksDetector.addResourceAttributes(new SparkConf(false), builder)
    val attrs = builder.build()
    attrs.get(io.opentelemetry.api.common.AttributeKey.booleanKey("databricks.is_databricks")) shouldBe null
  }

  // --- ucTableHeader ---

  test("ucTableHeader returns header when table specified") {
    DatabricksDetector.ucTableHeader(Some("catalog.schema.traces")) shouldBe
      Map("X-Databricks-UC-Table-Name" -> "catalog.schema.traces")
  }

  test("ucTableHeader returns empty when no table") {
    DatabricksDetector.ucTableHeader(None) shouldBe Map.empty
  }
}
