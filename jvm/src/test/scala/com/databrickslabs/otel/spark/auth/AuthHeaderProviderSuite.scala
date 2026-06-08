package com.databrickslabs.otel.spark.auth

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets

class AuthHeaderProviderSuite extends AnyFunSuite with Matchers {

  test("normalizeWorkspaceHost strips OTLP path for explicit OAuth") {
    AuthHeaderProvider.normalizeWorkspaceHost(
      "https://workspace.cloud.databricks.com/api/2.0/otel"
    ) shouldBe "https://workspace.cloud.databricks.com"
  }

  test("normalizeWorkspaceHost preserves host and port") {
    AuthHeaderProvider.normalizeWorkspaceHost(
      "https://workspace.cloud.databricks.com:8443"
    ) shouldBe "https://workspace.cloud.databricks.com:8443"
  }

  test("normalizeWorkspaceHost accepts bare workspace hostnames") {
    AuthHeaderProvider.normalizeWorkspaceHost(
      "workspace.cloud.databricks.com"
    ) shouldBe "https://workspace.cloud.databricks.com"
  }

  test("explicit OAuth uses basic auth client credentials flow") {
    @volatile var authorizationHeader: String = null
    @volatile var requestBody: String = null

    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/oidc/v1/token", new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = {
        authorizationHeader = exchange.getRequestHeaders.getFirst("Authorization")
        requestBody = new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8)
        val payload = """{"access_token":"test-token","expires_in":3600}""".getBytes(StandardCharsets.UTF_8)
        exchange.getResponseHeaders.add("Content-Type", "application/json")
        exchange.sendResponseHeaders(200, payload.length.toLong)
        val body = exchange.getResponseBody
        try body.write(payload)
        finally body.close()
      }
    })
    server.start()

    try {
      val provider = AuthHeaderProvider.create(
        host = "https://workspace.cloud.databricks.com/api/2.0/otel",
        clientId = "client-id",
        clientSecret = "client-secret",
        tokenUrl = Some(s"http://127.0.0.1:${server.getAddress.getPort}/oidc/v1/token"),
        scopes = "all-apis"
      )

      provider.validate()

      authorizationHeader shouldBe "Basic Y2xpZW50LWlkOmNsaWVudC1zZWNyZXQ="
      requestBody should include("grant_type=client_credentials")
      requestBody should include("scope=all-apis")
      requestBody should not include "client_id="
      requestBody should not include "client_secret="
      provider.headers().get("Authorization") shouldBe "Bearer test-token"
    } finally {
      server.stop(0)
    }
  }
}
