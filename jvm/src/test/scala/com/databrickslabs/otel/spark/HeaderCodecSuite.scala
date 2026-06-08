package com.databrickslabs.otel.spark

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class HeaderCodecSuite extends AnyFunSuite with Matchers {

  test("parse empty string returns empty map") {
    HeaderCodec.parse("") shouldBe Map.empty
  }

  test("parse null returns empty map") {
    HeaderCodec.parse(null) shouldBe Map.empty
  }

  test("parse whitespace-only returns empty map") {
    HeaderCodec.parse("   ") shouldBe Map.empty
  }

  test("parse single header") {
    HeaderCodec.parse("Authorization=Bearer tok") shouldBe Map("Authorization" -> "Bearer tok")
  }

  test("parse multiple headers") {
    HeaderCodec.parse("Authorization=Bearer tok,X-Custom=val") shouldBe
      Map("Authorization" -> "Bearer tok", "X-Custom" -> "val")
  }

  test("parse value containing equals sign") {
    // Only the first '=' is the delimiter
    HeaderCodec.parse("Authorization=Bearer a=b") shouldBe Map("Authorization" -> "Bearer a=b")
  }

  test("parse trims whitespace around keys and values") {
    HeaderCodec.parse(" key = value , key2 = value2 ") shouldBe
      Map("key" -> "value", "key2" -> "value2")
  }

  test("parse skips entries without equals sign") {
    HeaderCodec.parse("good=value,malformed,another=ok") shouldBe
      Map("good" -> "value", "another" -> "ok")
  }

  test("encode empty map returns empty string") {
    HeaderCodec.encode(Map.empty) shouldBe ""
  }

  test("encode null returns empty string") {
    HeaderCodec.encode(null) shouldBe ""
  }

  test("encode single header") {
    HeaderCodec.encode(Map("key" -> "value")) shouldBe "key=value"
  }

  test("round-trip preserves headers") {
    val headers = Map("Authorization" -> "Bearer tok", "X-Custom" -> "val")
    val encoded = HeaderCodec.encode(headers)
    HeaderCodec.parse(encoded) shouldBe headers
  }

  test("round-trip preserves value with equals sign") {
    val headers = Map("Authorization" -> "Bearer a=b=c")
    val encoded = HeaderCodec.encode(headers)
    HeaderCodec.parse(encoded) shouldBe headers
  }
}
