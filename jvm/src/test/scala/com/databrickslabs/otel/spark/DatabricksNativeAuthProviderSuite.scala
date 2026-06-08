package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.auth.DatabricksNativeAuthProvider
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class DatabricksNativeAuthProviderSuite extends AnyFunSuite with Matchers {

  test("headers uses normalized workspace host") {
    @volatile var seenHost = ""
    val provider = new DatabricksNativeAuthProvider(
      "example-workspace.cloud.databricks.com",
      new DatabricksNativeAuthProvider.HeaderSupplier {
        override def headers(workspaceHost: String): java.util.Map[String, String] = {
          seenHost = workspaceHost
          java.util.Map.of("Authorization", "Bearer demo-token")
        }
      }
    )

    provider.headers().get("Authorization") shouldBe "Bearer demo-token"
    seenHost shouldBe "https://example-workspace.cloud.databricks.com"
  }

  test("validate succeeds when authorization header is present") {
    val provider = new DatabricksNativeAuthProvider(
      "https://example-workspace.cloud.databricks.com",
      new DatabricksNativeAuthProvider.HeaderSupplier {
        override def headers(workspaceHost: String): java.util.Map[String, String] =
          java.util.Map.of("Authorization", "Bearer demo-token")
      }
    )

    noException should be thrownBy provider.validate()
  }

  test("validate fails when authorization header is missing") {
    val provider = new DatabricksNativeAuthProvider(
      "https://example-workspace.cloud.databricks.com",
      new DatabricksNativeAuthProvider.HeaderSupplier {
        override def headers(workspaceHost: String): java.util.Map[String, String] =
          java.util.Map.of("X-Test", "missing-auth")
      }
    )

    val ex = intercept[RuntimeException] {
      provider.validate()
    }
    ex.getMessage should include("Authorization header")
  }
}
