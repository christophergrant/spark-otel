package com.databrickslabs.otel.spark.databricks

import io.opentelemetry.api.common.AttributesBuilder
import org.apache.spark.SparkConf

/**
 * Detects Databricks environment from SparkConf and provides resource attributes,
 * endpoint auto-resolution, and UC table header generation.
 *
 * No-op on OSS Spark — all methods are safe to call regardless of environment.
 */
object DatabricksDetector {

  private val Tags = "spark.databricks.clusterUsageTags."
  private val JobClusterNameRunPattern = """\bjob-(\d+)-run-(\d+)\b""".r
  private val WorkspaceUrlConfKey = "spark.databricks.workspaceUrl"
  private val WorkspaceHostEnvKeys = Seq("DATABRICKS_HOST")
  private val RuntimeEnvKeys = Seq("DATABRICKS_RUNTIME_VERSION")
  private val ClusterNameConfKeys = Seq(Tags + "clusterName", "spark.databricks.cluster.name")
  private val ClusterNameEnvKeys = Seq("DATABRICKS_CLUSTER_NAME")
  private val JobIdConfKeys = Seq(Tags + "jobId", "spark.databricks.job.id")
  private val JobIdEnvKeys = Seq("DATABRICKS_JOB_ID")
  private val JobRunIdConfKeys = Seq(
    Tags + "jobRunId",
    Tags + "runId",
    "spark.databricks.job.runId",
    "spark.databricks.jobRunId",
    "spark.databricks.job.run.id"
  )
  private val TaskRunIdConfKeys = Seq(
    Tags + "taskRunId",
    Tags + "jobRunTaskId",
    Tags + "runIdInJob",
    "spark.databricks.job.run.task.id",
    "spark.databricks.job.task.runId",
    "spark.databricks.task.runId",
    "spark.databricks.taskRunId"
  )
  private val TaskKeyConfKeys = Seq(
    Tags + "taskKey",
    Tags + "runName",
    "spark.databricks.job.taskKey",
    "spark.databricks.taskKey"
  )
  private val JobRunIdEnvKeys = Seq("DATABRICKS_JOB_RUN_ID", "DATABRICKS_RUN_ID", "DATABRICKS_IDEMPOTENCY_TOKEN")
  private val TaskRunIdEnvKeys = Seq("DATABRICKS_JOB_RUN_TASK_ID", "DATABRICKS_TASK_RUN_ID")
  private val TaskKeyEnvKeys = Seq("DATABRICKS_TASK_KEY")

  /** Returns true if the SparkConf indicates a Databricks environment. */
  def isDatabricks(conf: SparkConf): Boolean =
    resolveWorkspaceHost(conf).isDefined || firstEnv(RuntimeEnvKeys).exists(_.nonEmpty)

  /** Resolve the Databricks workspace host from SparkConf or environment. */
  def resolveWorkspaceHost(conf: SparkConf): Option[String] =
    conf.getOption(WorkspaceUrlConfKey)
      .orElse(firstEnv(WorkspaceHostEnvKeys))
      .map(normalizeHost)
      .filter(_.nonEmpty)

  /**
   * Auto-derive the Databricks OTLP endpoint from the workspace URL.
   * Returns None if not on Databricks or workspace URL is missing.
   */
  def resolveEndpoint(conf: SparkConf): Option[String] =
    resolveWorkspaceHost(conf).map(host => s"https://$host/api/2.0/otel")

  /** Returns true when the endpoint targets the same Databricks workspace host. */
  def isWorkspaceEndpoint(workspaceHost: String, endpoint: String): Boolean =
    normalizeHost(workspaceHost).nonEmpty && endpointHost(endpoint).contains(normalizeHost(workspaceHost))

  /** Returns true when the endpoint targets the workspace resolved from the given SparkConf. */
  def isWorkspaceOtlpEndpoint(conf: SparkConf, endpoint: String): Boolean =
    resolveWorkspaceHost(conf).exists(isWorkspaceEndpoint(_, endpoint))

  /** Returns true when the endpoint looks like a Databricks workspace OTLP endpoint. */
  def isWorkspaceOtlpEndpoint(endpoint: String): Boolean = {
    val normalized = Option(endpoint).map(_.trim).getOrElse("")
    endpointHost(normalized).isDefined && normalized.toLowerCase.matches("^https?://[^/]+/api/2\\.0/otel/?$")
  }

  /** Resolve effective OTLP endpoint: auto-detect from workspace URL on Databricks if default. */
  def resolveEffectiveEndpoint(config: com.databrickslabs.otel.spark.ListenerConfig, conf: SparkConf): String =
    if (config.endpoint == "http://localhost:4318" && isDatabricks(conf))
      resolveEndpoint(conf).getOrElse(config.endpoint)
    else
      config.endpoint

  /** Extract the host component from an endpoint string. */
  def endpointHost(endpoint: String): Option[String] =
    Option(endpoint)
      .map(normalizeHost)
      .filter(_.nonEmpty)

  /**
   * Detect the Databricks compute type from SparkConf.
   *
   * Uses clusterSource usage tag (JOB, PIPELINE, UI, API) and falls back to
   * heuristics like the presence of pipelines.id for SDP.
   */
  def detectComputeType(conf: SparkConf): String = {
    // SDP pipeline (spark conf set by the pipeline runtime)
    if (conf.getOption("pipelines.id").isDefined) return "dlt_pipeline"

    val clusterSource = conf.getOption(Tags + "clusterSource").getOrElse("")
    clusterSource.toUpperCase match {
      case "JOB"                              => "job_cluster"
      case "PIPELINE" | "PIPELINE_MAINTENANCE" => "dlt_pipeline"
      case "SERVERLESS"                       => "serverless"
      case source if source.nonEmpty          => "interactive"
      case _ =>
        // No clusterSource tag — fall back to jobId heuristic
        if (conf.getOption(Tags + "jobId").isDefined) "job_cluster" else "unknown"
    }
  }

  /**
   * Add Databricks-specific resource attributes to the builder.
   * No-op if the SparkConf doesn't contain Databricks usage tags.
   */
  def addResourceAttributes(conf: SparkConf, builder: AttributesBuilder): Unit = {
    val mappings = Seq(
      (Tags + "orgId")           -> "databricks.workspace.id",
      (Tags + "clusterId")       -> "databricks.cluster.id",
      (Tags + "clusterName")     -> "databricks.cluster.name",
      (Tags + "clusterSource")   -> "databricks.cluster.source",
      (Tags + "sparkVersion")    -> "databricks.runtime.version",
      (Tags + "jobId")           -> "databricks.job.id",
      (Tags + "region")          -> "cloud.region",
      (Tags + "cloudProvider")   -> "cloud.provider",
      (Tags + "clusterPolicyId") -> "databricks.cluster.policy.id",
      (Tags + "poolId")          -> "databricks.instance.pool.id",
      (Tags + "clusterCreator")  -> "databricks.cluster.creator",
    )

    var found = false
    mappings.foreach { case (confKey, attrKey) =>
      conf.getOption(confKey).foreach { v =>
        builder.put(attrKey, v)
        found = true
      }
    }

    if (found) {
      resolveWorkspaceHost(conf).foreach(v => builder.put("databricks.workspace.url", v))
      firstValue(conf, JobRunIdConfKeys, JobRunIdEnvKeys)
        .orElse(clusterNameRunId(conf))
        .foreach(v => builder.put("databricks.job.run.id", v))
      firstValue(conf, TaskRunIdConfKeys, TaskRunIdEnvKeys).foreach(v => builder.put("databricks.job.run.task.id", v))
      firstValue(conf, TaskKeyConfKeys, TaskKeyEnvKeys).foreach(v => builder.put("databricks.job.task.key", v))
      conf.getOption("spark.databricks.notebook.path").foreach(v => builder.put("databricks.notebook.path", v))
      builder.put("databricks.compute.type", detectComputeType(conf))
    }

    // Spark UI URL
    conf.getOption("spark.org.apache.hadoop.yarn.server.webproxy.amfilter.AmIpFilter.param.PROXY_URI_BASES")
      .orElse(conf.getOption("spark.ui.proxyBase").map(base => s"http://localhost:4040$base"))
      .foreach(v => builder.put("spark.ui.url", v))
  }

  /** Returns the UC table routing header map, or empty if no table specified. */
  def ucTableHeader(table: Option[String]): Map[String, String] =
    table.map(t => Map("X-Databricks-UC-Table-Name" -> t)).getOrElse(Map.empty)

  private def firstValue(conf: SparkConf, confKeys: Seq[String], envKeys: Seq[String]): Option[String] =
    firstConf(conf, confKeys).orElse(firstEnv(envKeys))

  private def firstConf(conf: SparkConf, keys: Seq[String]): Option[String] =
    keys.iterator
      .map(conf.getOption)
      .collectFirst { case Some(v) if v.nonEmpty => v }

  private def firstEnv(keys: Seq[String]): Option[String] =
    keys.iterator
      .map(k => Option(System.getenv(k)))
      .collectFirst { case Some(v) if v.nonEmpty => v }

  private def clusterNameRunId(conf: SparkConf): Option[String] =
    for {
      clusterName <- firstValue(conf, ClusterNameConfKeys, ClusterNameEnvKeys)
      jobId <- firstValue(conf, JobIdConfKeys, JobIdEnvKeys)
      matched <- JobClusterNameRunPattern.findFirstMatchIn(clusterName)
      if matched.group(1) == jobId
    } yield matched.group(2)

  private def normalizeHost(raw: String): String =
    Option(raw).map(_.trim.toLowerCase).getOrElse("")
      .replaceFirst("^https?://", "")
      .takeWhile(c => c != '/' && c != ':')
}
