package com.databrickslabs.otel.spark

import com.databrickslabs.otel.spark.executor.OtelTaskPlugin
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class OtelTaskPluginSuite extends AnyFunSuite with Matchers {

  test("OtelTaskPlugin creates driver and executor plugins") {
    val plugin = new OtelTaskPlugin()
    plugin.driverPlugin() should not be null
    plugin.executorPlugin() should not be null
  }

  test("TaskExecutorPlugin.init is no-op with empty extraConf") {
    val plugin = new OtelTaskPlugin()
    val executorPlugin = plugin.executorPlugin()
    // Should not throw with empty config (disabled state)
    noException should be thrownBy executorPlugin.init(null, new java.util.HashMap[String, String]())
  }

  test("TaskExecutorPlugin.init is no-op with null extraConf") {
    val plugin = new OtelTaskPlugin()
    val executorPlugin = plugin.executorPlugin()
    noException should be thrownBy executorPlugin.init(null, null)
  }

  test("TaskExecutorPlugin.onTaskStart is no-op when disabled") {
    val plugin = new OtelTaskPlugin()
    val executorPlugin = plugin.executorPlugin()
    executorPlugin.init(null, new java.util.HashMap[String, String]())
    // Should not throw when disabled
    noException should be thrownBy executorPlugin.onTaskStart()
  }

  test("TaskExecutorPlugin.onTaskSucceeded is no-op when disabled") {
    val plugin = new OtelTaskPlugin()
    val executorPlugin = plugin.executorPlugin()
    executorPlugin.init(null, new java.util.HashMap[String, String]())
    noException should be thrownBy executorPlugin.onTaskSucceeded()
  }

  test("TaskExecutorPlugin.onTaskFailed is no-op when disabled") {
    val plugin = new OtelTaskPlugin()
    val executorPlugin = plugin.executorPlugin()
    executorPlugin.init(null, new java.util.HashMap[String, String]())
    noException should be thrownBy executorPlugin.onTaskFailed(null)
  }

  test("TaskExecutorPlugin.shutdown is no-op when never initialized") {
    val plugin = new OtelTaskPlugin()
    val executorPlugin = plugin.executorPlugin()
    noException should be thrownBy executorPlugin.shutdown()
  }
}
