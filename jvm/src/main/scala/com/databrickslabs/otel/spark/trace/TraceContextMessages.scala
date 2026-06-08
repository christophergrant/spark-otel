package com.databrickslabs.otel.spark.trace

/** Serializable RPC messages for executor→driver trace context exchange. */

case class TraceContextRequest(stageId: Int, attemptId: Int) extends Serializable

/** @param traceparent W3C traceparent string, or null if not found. */
case class TraceContextResponse(traceparent: String) extends Serializable
