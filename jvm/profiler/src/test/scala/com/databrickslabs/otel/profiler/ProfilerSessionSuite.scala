package com.databrickslabs.otel.profiler

import org.scalatest.funsuite.AnyFunSuite

class ProfilerSessionSuite extends AnyFunSuite {

  test("NoOpSession.start does nothing") {
    NoOpSession.start("wall", "10ms")
    // no exception
  }

  test("NoOpSession.stopAndDump returns None") {
    assert(NoOpSession.stopAndDump().isEmpty)
  }

  test("mock session captures start and stopAndDump") {
    val mock = new MockProfilerSession
    mock.start("cpu", "5ms")
    assert(mock.startCalls == Seq(("cpu", "5ms")))

    mock.nextSnapshot = Some(ProfileSnapshot("foo;bar 100", 100))
    val result = mock.stopAndDump()
    assert(result.contains(ProfileSnapshot("foo;bar 100", 100)))
    assert(mock.stopCalls == 1)
  }

  test("mock session returns None when no snapshot set") {
    val mock = new MockProfilerSession
    assert(mock.stopAndDump().isEmpty)
  }

  test("ProfileSnapshot holds collapsed text and sample count") {
    val snap = ProfileSnapshot("a;b 10\nc;d 20", 30)
    assert(snap.collapsed == "a;b 10\nc;d 20")
    assert(snap.samples == 30)
  }
}

class MockProfilerSession extends ProfilerSession {
  var startCalls: Seq[(String, String)] = Seq.empty
  var stopCalls: Int = 0
  var nextSnapshot: Option[ProfileSnapshot] = None

  override def start(event: String, interval: String): Unit =
    startCalls = startCalls :+ ((event, interval))

  override def stopAndDump(): Option[ProfileSnapshot] = {
    stopCalls += 1
    nextSnapshot
  }
}
