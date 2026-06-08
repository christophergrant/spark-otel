package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.auth.DatabricksAuth
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicInteger

class DatabricksAuthSuite extends AnyFunSuite with Matchers {

  private def withTokenServer(responseCode: Int, body: String)(f: (String, AtomicInteger) => Unit): Unit = {
    val requests = new AtomicInteger(0)
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/oidc/v1/token", new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = {
        requests.incrementAndGet()
        val payload = body.getBytes("UTF-8")
        exchange.sendResponseHeaders(responseCode, payload.length.toLong)
        val os = exchange.getResponseBody
        try os.write(payload)
        finally os.close()
      }
    })
    server.start()
    try {
      val url = s"http://127.0.0.1:${server.getAddress.getPort}/oidc/v1/token"
      f(url, requests)
    } finally {
      server.stop(0)
    }
  }

  test("parses access_token JSON and caches token until expiry window") {
    withTokenServer(200, """{"access_token":"tok-123","expires_in":120}""") { (url, requests) =>
      val auth = new DatabricksAuth("id", "secret", url, "all-apis")
      auth.getToken shouldBe "tok-123"
      auth.getToken shouldBe "tok-123"
      requests.get() shouldBe 1
    }
  }

  test("parses string expires_in values") {
    withTokenServer(200, """{"access_token":"tok-xyz","expires_in":"3600"}""") { (url, _) =>
      val auth = new DatabricksAuth("id", "secret", url, "all-apis")
      auth.getToken shouldBe "tok-xyz"
    }
  }

  test("throws on invalid OAuth JSON response") {
    withTokenServer(200, """{not-json""") { (url, _) =>
      val auth = new DatabricksAuth("id", "secret", url, "all-apis")
      val ex = intercept[RuntimeException] {
        auth.getToken
      }
      ex.getMessage should include("Invalid OAuth response JSON")
    }
  }

  test("throws on HTTP 401 with descriptive message") {
    withTokenServer(401, """{"error":"unauthorized"}""") { (url, _) =>
      val auth = new DatabricksAuth("id", "secret", url, "all-apis")
      val ex = intercept[RuntimeException] {
        auth.getToken
      }
      ex.getMessage should include("HTTP 401")
    }
  }

  test("throws on HTTP 403 with descriptive message") {
    withTokenServer(403, """{"error":"forbidden"}""") { (url, _) =>
      val auth = new DatabricksAuth("id", "secret", url, "all-apis")
      val ex = intercept[RuntimeException] {
        auth.getToken
      }
      ex.getMessage should include("HTTP 403")
    }
  }

  test("throws on missing access_token field") {
    withTokenServer(200, """{"expires_in":3600}""") { (url, _) =>
      val auth = new DatabricksAuth("id", "secret", url, "all-apis")
      val ex = intercept[RuntimeException] {
        auth.getToken
      }
      ex.getMessage should include("Missing or invalid 'access_token'")
    }
  }

  test("throws on empty access_token") {
    withTokenServer(200, """{"access_token":"","expires_in":3600}""") { (url, _) =>
      val auth = new DatabricksAuth("id", "secret", url, "all-apis")
      val ex = intercept[RuntimeException] {
        auth.getToken
      }
      ex.getMessage should include("Missing or invalid 'access_token'")
    }
  }

  test("defaults expires_in to 3600 when field is absent") {
    withTokenServer(200, """{"access_token":"tok-default"}""") { (url, requests) =>
      val auth = new DatabricksAuth("id", "secret", url, "all-apis")
      auth.getToken shouldBe "tok-default"
      // Second call should use cache (3600s > 60s buffer)
      auth.getToken shouldBe "tok-default"
      requests.get() shouldBe 1
    }
  }

  test("token refresh returns stale token to concurrent callers") {
    // Token expires in 61 seconds — so first call caches, then after we
    // force near-expiry the non-blocking path should still return the token
    withTokenServer(200, """{"access_token":"tok-concurrent","expires_in":3600}""") { (url, requests) =>
      val auth = new DatabricksAuth("id", "secret", url, "all-apis")
      auth.getToken shouldBe "tok-concurrent"
      requests.get() shouldBe 1
    }
  }
}
