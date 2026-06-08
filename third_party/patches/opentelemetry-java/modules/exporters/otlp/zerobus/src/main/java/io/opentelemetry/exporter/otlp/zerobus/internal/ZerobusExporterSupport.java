/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package io.opentelemetry.exporter.otlp.zerobus.internal;

import io.opentelemetry.exporter.internal.metrics.ExporterInstrumentation;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.common.internal.ComponentId;
import io.opentelemetry.sdk.common.internal.StandardComponentId;
import io.opentelemetry.sdk.common.internal.ThrottlingLogger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class ZerobusExporterSupport {

  private static final Logger internalLogger =
      Logger.getLogger(ZerobusExporterSupport.class.getName());

  private final ThrottlingLogger logger = new ThrottlingLogger(internalLogger);
  private final AtomicBoolean shutdown = new AtomicBoolean();
  private final String type;
  private final Duration timeout;
  private final ZerobusSharedStreamRegistry.SharedStreamHandle streamHandle;
  private final ExporterInstrumentation exporterMetrics;

  @FunctionalInterface
  public interface PayloadWriter {
    void writeTo(Consumer<byte[]> consumer);
  }

  public ZerobusExporterSupport(
      StandardComponentId.ExporterType exporterType,
      Duration timeout,
      ZerobusSharedStreamRegistry.SharedStreamHandle streamHandle,
      ZerobusExporterBuilderState builderState) {
    this.type = exporterType.signal().logFriendlyName();
    this.timeout = timeout;
    this.streamHandle = streamHandle;
    this.exporterMetrics =
        new ExporterInstrumentation(
            builderState.getInternalTelemetryVersion(),
            builderState.getMeterProviderSupplier(),
            ComponentId.generateLazy(exporterType),
            builderState.buildStreamKey(exporterType).getServerEndpoint());
  }

  public CompletableResultCode export(int numItems, PayloadWriter payloadWriter) {
    if (shutdown.get()) {
      return CompletableResultCode.ofFailure();
    }

    ExporterInstrumentation.Recording metricRecording =
        exporterMetrics.startRecordingExport(numItems);
    List<CompletableResultCode> results = new ArrayList<>(Math.max(1, numItems));
    try {
      payloadWriter.writeTo(payload -> results.add(streamHandle.submit(payload, timeout)));
    } catch (Throwable t) {
      metricRecording.finishFailed(t);
      logger.log(Level.SEVERE, "Failed to serialize " + type + " rows for Zerobus export", t);
      return CompletableResultCode.ofExceptionalFailure(t);
    }

    CompletableResultCode result = CompletableResultCode.ofAll(results);
    result.whenComplete(
        () -> {
          if (result.isSuccess()) {
            metricRecording.finishSuccessful();
            return;
          }
          Throwable throwable = result.getFailureThrowable();
          if (throwable != null) {
            metricRecording.finishFailed(throwable);
            logger.log(
                Level.WARNING,
                "Failed to export "
                    + type
                    + "s over Zerobus. Error message: "
                    + throwable.getMessage(),
                throwable);
            return;
          }
          metricRecording.finishFailed("failed");
          logger.log(Level.WARNING, "Failed to export " + type + "s over Zerobus.");
        });
    return result;
  }

  public CompletableResultCode flush() {
    if (shutdown.get()) {
      return CompletableResultCode.ofFailure();
    }
    return streamHandle.flush();
  }

  public CompletableResultCode shutdown() {
    if (!shutdown.compareAndSet(false, true)) {
      return CompletableResultCode.ofSuccess();
    }
    return streamHandle.release();
  }
}
