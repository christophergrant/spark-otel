package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.connect.ConnectInstrumentation
import com.databrickslabs.otel.spark.databricks.DatabricksDetector
import io.grpc.Channel
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class ConnectInstrumentationSuite extends AnyFunSuite with Matchers {

  private class Parent {
    val parentField: String = "parent"
  }

  private class Child extends Parent {
    val childField: Int = 42
  }

  private class WithChannel extends Parent {
    val channel: Channel = null
  }

  test("getAllFields traverses class hierarchy") {
    val fields = ConnectInstrumentation.getAllFields(classOf[Child])
    val names = fields.map(_.getName)
    names should contain("childField")
    names should contain("parentField")
  }

  test("findField finds field defined in superclass") {
    val field = ConnectInstrumentation.findField(classOf[Child], "parentField")
    field.getName shouldBe "parentField"
  }

  test("findField throws NoSuchFieldException for missing field") {
    assertThrows[NoSuchFieldException] {
      ConnectInstrumentation.findField(classOf[Child], "nonExistent")
    }
  }

  test("hasChannelField detects Channel-typed field") {
    ConnectInstrumentation.hasChannelField(classOf[WithChannel]) shouldBe true
    ConnectInstrumentation.hasChannelField(classOf[Child]) shouldBe false
  }

  test("buildSparkConf preserves runtime Databricks keys for bootstrap detection") {
    val spark = SparkSession.builder()
      .master("local[1]")
      .appName("connect-bootstrap-test")
      .config("spark.ui.enabled", "false")
      .config("spark.databricks.workspaceUrl", "example-workspace.cloud.databricks.com")
      .config("spark.otel.service.name", "connect-test")
      .getOrCreate()

    try {
      val conf = ConnectInstrumentation.buildSparkConf(spark)

      conf.getOption("spark.databricks.workspaceUrl") shouldBe Some("example-workspace.cloud.databricks.com")
      conf.getOption("spark.otel.service.name") shouldBe Some("connect-test")
      DatabricksDetector.resolveEndpoint(conf) shouldBe Some(
        "https://example-workspace.cloud.databricks.com/api/2.0/otel"
      )
    } finally {
      spark.stop()
    }
  }
}
