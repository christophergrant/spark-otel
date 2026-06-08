package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.auth.{AuthHeaderProvider, StaticTokenAuthProvider}
import com.databrickslabs.otel.spark.executor.PluginAuthResolver
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class PluginAuthResolverSuite extends AnyFunSuite with Matchers {

  private class StubProvider(val name: String) extends AuthHeaderProvider {
    override def headers(): java.util.Map[String, String] = java.util.Collections.emptyMap()
    override def validate(): Unit = ()
  }

  test("explicit OAuth takes precedence over static token") {
    val resolved = PluginAuthResolver.resolve(
      endpoint = "https://collector.example.com",
      staticToken = Some("static-token"),
      oauthClientId = Some("client-id"),
      oauthClientSecret = Some("client-secret"),
      oauthTokenUrl = None,
      oauthScopes = "all-apis",
      context = "test",
      oauthFactory = (_, _, _, _, _) => new StubProvider("oauth")
    )

    resolved should not be empty
    resolved.get.asInstanceOf[StubProvider].name shouldBe "oauth"
  }

  test("OAuth failure does not fall back to static token") {
    val resolved = PluginAuthResolver.resolve(
      endpoint = "https://collector.example.com",
      staticToken = Some("static-token"),
      oauthClientId = Some("client-id"),
      oauthClientSecret = Some("client-secret"),
      oauthTokenUrl = None,
      oauthScopes = "all-apis",
      context = "test",
      oauthFactory = (_, _, _, _, _) => throw new RuntimeException("oauth failed")
    )

    resolved shouldBe None
  }

  test("static token is used when OAuth is not configured") {
    val resolved = PluginAuthResolver.resolve(
      endpoint = "https://collector.example.com",
      staticToken = Some("static-token"),
      oauthClientId = None,
      oauthClientSecret = None,
      oauthTokenUrl = None,
      oauthScopes = "all-apis",
      context = "test"
    )

    resolved should not be empty
    resolved.get shouldBe a[StaticTokenAuthProvider]
  }

  test("returns None when no auth is configured on Databricks") {
    val resolved = PluginAuthResolver.resolve(
      endpoint = "https://workspace.cloud.databricks.com/api/2.0/otel",
      staticToken = None,
      oauthClientId = None,
      oauthClientSecret = None,
      oauthTokenUrl = None,
      oauthScopes = "all-apis",
      context = "test"
    )

    resolved shouldBe None
  }

  test("returns None when no auth is configured off Databricks") {
    val resolved = PluginAuthResolver.resolve(
      endpoint = "https://collector.example.com",
      staticToken = None,
      oauthClientId = None,
      oauthClientSecret = None,
      oauthTokenUrl = None,
      oauthScopes = "all-apis",
      context = "test"
    )

    resolved shouldBe None
  }
}
