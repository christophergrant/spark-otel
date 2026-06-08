package com.databrickslabs.otel.profiler;

import java.lang.instrument.Instrumentation;

/**
 * Javaagent entry point. The JVM agent spec requires a true
 * {@code public static void premain} — Scala's static forwarder
 * generation is fragile across compiler versions, so this is plain Java.
 */
public class ProfilingAgent {
    public static void premain(String agentArgs, Instrumentation inst) {
        Thread t = new Thread(ProfilingLoop::run, "pyspark_otel-profiler");
        t.setDaemon(true);
        t.start();
    }
}
