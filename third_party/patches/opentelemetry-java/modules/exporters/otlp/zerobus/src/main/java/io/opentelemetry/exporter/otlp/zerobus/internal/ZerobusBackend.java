/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

interface ZerobusBackend {

  long ingest(byte[] payload) throws Exception;

  void flush() throws Exception;

  void close() throws Exception;
}
