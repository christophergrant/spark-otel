plugins {
  id("otel.protobuf-conventions")
  id("otel.publish-conventions")

  id("otel.animalsniffer-conventions")
}

description = "OpenTelemetry Protocol (OTLP) Zerobus Exporters"
otelJava.moduleName.set("io.opentelemetry.exporter.otlp.zerobus")
base.archivesName.set("opentelemetry-exporter-otlp-zerobus")

dependencies {
  api(project(":sdk:trace"))
  api(project(":sdk:metrics"))
  api(project(":sdk:logs"))
  api(project(":exporters:otlp:profiles"))

  implementation(project(":exporters:common"))
  implementation(project(":exporters:otlp:common"))
  implementation("com.databricks:zerobus-ingest-sdk:1.0.0")
  implementation("com.google.protobuf:protobuf-java")
  implementation("io.opentelemetry.proto:opentelemetry-proto")

  testImplementation(project(":sdk:testing"))
  testImplementation(project(":exporters:otlp:testing-internal"))
}

tasks {
  checkstyleMain {
    // Generated protobuf classes do not follow repo style rules.
    source = fileTree("src/main/java")
  }
}
