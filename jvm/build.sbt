        lazy val localOtelVersion = "1.61.0-SNAPSHOT"
        lazy val localOtelAlphaVersion = "1.61.0-alpha-SNAPSHOT"
        lazy val otelProtoVersion = "1.9.0-alpha"

        def localOtelBase(base: File): File = {
          val candidates = Seq(
            sys.env.get("SPARK_OTEL_OTEL_JAVA_DIR").map(file),
            Some(base / "third_party" / "opentelemetry-java"),
            Some(base / "opentelemetry-java"),
            Some(base / ".." / "third_party" / "opentelemetry-java"),
            Some(base / ".." / "opentelemetry-java")
          ).flatten

          candidates.find(_.exists()).getOrElse {
            throw new IllegalArgumentException(
              "Could not locate the OpenTelemetry Java fork. " +
                "Checked SPARK_OTEL_OTEL_JAVA_DIR, ./third_party/opentelemetry-java, ./opentelemetry-java, " +
                "../third_party/opentelemetry-java, and ../opentelemetry-java."
            )
          }
        }

        def localOtelJar(base: File, relativePath: String): File =
          localOtelBase(base) / relativePath

        def requiredLocalOtelJars(base: File, relativePaths: Seq[String]): Seq[File] = {
          val otelBase = localOtelBase(base)
          val jars = relativePaths.map(localOtelJar(base, _))
          val missing = jars.filterNot(_.exists())
          require(
            missing.isEmpty,
            "Missing local OpenTelemetry jars under " + otelBase.getAbsolutePath +
              ". Run ./scripts/bootstrap-jvm.sh to build the fork first. Missing:\n" +
              missing.map(_.getAbsolutePath).mkString("\n")
          )
          jars
        }

        def currentJavaFeature: Int =
          sys.props
            .get("java.specification.version")
            .orElse(sys.props.get("java.version"))
            .map(_.stripPrefix("1.").takeWhile(_.isDigit))
            .filter(_.nonEmpty)
            .map(_.toInt)
            .getOrElse(17)

        def preferredTestJavaHome: Option[File] = {
          val candidates = Seq(
            sys.env.get("JAVA17_HOME"),
            sys.env.get("JDK17_HOME"),
            Some("/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home")
          ).flatten.map(file)
          candidates.find(_.exists())
        }

        lazy val localOtelCompileJarPaths = Seq(
          s"api/all/build/libs/opentelemetry-api-$localOtelVersion.jar",
          s"common/build/libs/opentelemetry-common-$localOtelVersion.jar",
          s"context/build/libs/opentelemetry-context-$localOtelVersion.jar",
          s"sdk/all/build/libs/opentelemetry-sdk-$localOtelVersion.jar",
          s"sdk/common/build/libs/opentelemetry-sdk-common-$localOtelVersion.jar",
          s"sdk/logs/build/libs/opentelemetry-sdk-logs-$localOtelVersion.jar",
          s"sdk/metrics/build/libs/opentelemetry-sdk-metrics-$localOtelVersion.jar",
          s"sdk/trace/build/libs/opentelemetry-sdk-trace-$localOtelVersion.jar",
          s"sdk/trace-shaded-deps/build/libs/opentelemetry-sdk-trace-shaded-deps-$localOtelVersion-all.jar",
          s"sdk-extensions/autoconfigure-spi/build/libs/opentelemetry-sdk-extension-autoconfigure-spi-$localOtelVersion.jar",
          s"exporters/common/build/libs/opentelemetry-exporter-common-$localOtelVersion.jar",
          s"exporters/otlp/common/build/libs/opentelemetry-exporter-otlp-common-$localOtelVersion.jar",
          s"exporters/otlp/all/build/libs/opentelemetry-exporter-otlp-$localOtelVersion.jar",
          s"exporters/otlp/profiles/build/libs/opentelemetry-exporter-otlp-profiles-$localOtelAlphaVersion.jar",
          s"exporters/otlp/zerobus/build/libs/opentelemetry-exporter-otlp-zerobus-$localOtelAlphaVersion.jar",
          s"exporters/sender/okhttp/build/libs/opentelemetry-exporter-sender-okhttp-$localOtelVersion.jar"
        )

        lazy val localOtelTestJarPaths = Seq(
          s"sdk/testing/build/libs/opentelemetry-sdk-testing-$localOtelVersion.jar",
          s"testing-internal/build/libs/opentelemetry-testing-internal-$localOtelVersion.jar"
        )

        lazy val root = (project in file("."))
          .settings(
            name := "otel-spark-listener",
            organization := "com.databrickslabs.otel",
            version := "0.1.0",
            scalaVersion := "2.13.15",
            javacOptions ++= Seq("-source", "17", "-target", "17"),
            scalacOptions ++= Seq("-release", "17", "-deprecation", "-feature"),

            Compile / unmanagedJars ++= requiredLocalOtelJars(baseDirectory.value, localOtelCompileJarPaths),
            Test / unmanagedJars ++= requiredLocalOtelJars(baseDirectory.value, localOtelTestJarPaths),

            libraryDependencies ++= Seq(
              // Spark (provided — already on the cluster)
              "org.apache.spark" %% "spark-core" % "4.0.0" % "provided",
              "org.apache.spark" %% "spark-sql"  % "4.0.0" % "provided",

              // Codahale metrics (provided — comes from Spark at runtime)
              "io.dropwizard.metrics" % "metrics-core" % "4.2.30" % "provided",

              // gRPC API (provided — on classpath at runtime on Spark Connect / Databricks Serverless)
              "io.grpc" % "grpc-api" % "1.62.2" % "provided",

              // Databricks SDK (provided — on Databricks clusters; falls back to manual OAuth on OSS Spark)
              "com.databricks" % "databricks-sdk-java" % "0.64.0" % "provided",

              // Zerobus streaming ingest SDK (from Maven Central)
              "com.databricks" % "zerobus-ingest-sdk" % "1.0.0",

              // Explicit non-OTel runtime dependencies for the nested local OTel jars.
              "com.google.protobuf" % "protobuf-java" % "4.34.0",
              "com.squareup.okhttp3" % "okhttp-jvm" % "5.3.2",
              "javax.annotation" % "javax.annotation-api" % "1.3.2",

              // OAuth fallback JSON parsing
              "com.google.code.gson" % "gson" % "2.13.2",

              // Test
              "io.opentelemetry.proto" % "opentelemetry-proto" % otelProtoVersion % Test,
              "org.scalatest"         %% "scalatest"           % "3.2.19"       % Test,
              "org.apache.spark"      %% "spark-core"          % "4.0.0"        % Test classifier "tests",
              "org.apache.spark"      %% "spark-sql"           % "4.0.0"        % Test classifier "tests",
            ),

            // Assembly settings
            assembly / assemblyJarName := "otel-spark-listener-assembly.jar",
            assembly / assemblyMergeStrategy := {
              case PathList("META-INF", "services", _*)  => MergeStrategy.concat
              case PathList("META-INF", "MANIFEST.MF")   => MergeStrategy.discard
              case PathList("META-INF", "versions", _*)  => MergeStrategy.first
              case PathList("META-INF", _*)              => MergeStrategy.discard
              case "module-info.class"                   => MergeStrategy.discard
              case x if x.endsWith(".proto")             => MergeStrategy.first
              case x if x.endsWith(".properties")        => MergeStrategy.first
              case _                                     => MergeStrategy.first
            },
            assembly / assemblyShadeRules := Seq(
              ShadeRule.rename("io.opentelemetry.**"  -> "com.databrickslabs.otel.shaded.io.opentelemetry.@1").inAll,
              ShadeRule.rename("io.grpc.**"           -> "com.databrickslabs.otel.shaded.io.grpc.@1").inAll,
              ShadeRule.rename("com.google.**"        -> "com.databrickslabs.otel.shaded.com.google.@1").inAll,
              ShadeRule.rename("okhttp3.**"           -> "com.databrickslabs.otel.shaded.okhttp3.@1").inAll,
              ShadeRule.rename("okio.**"              -> "com.databrickslabs.otel.shaded.okio.@1").inAll,
            ),

            // Don't include Scala library in assembly (it's on the cluster)
            assembly / assemblyOption ~= { _.withIncludeScala(false) },

            // Test settings
            Test / fork := true,
            // Spark 4 still reaches Hadoop auth code that relies on Subject.getSubject(),
            // which Java 24+ removed. Prefer a local Java 17 runtime for forked tests.
            Test / javaHome := preferredTestJavaHome.filter(_ => currentJavaFeature >= 24),
            Test / testOptions += Tests.Exclude(Seq(
              "com.databrickslabs.otel.spark.DatabricksExportTest",
              "com.databrickslabs.otel.spark.DiagIntegrationTest",
            )),
            Test / testOptions += {
              val manualOtlpTag = "com.databrickslabs.otel.spark.tags.ManualOtlp"
              val includeOrExclude =
                if (sys.env.get("SPARK_OTEL_RUN_LOCAL_OTLP_SMOKE").contains("1")) "-n" else "-l"
              Tests.Argument(TestFrameworks.ScalaTest, includeOrExclude, manualOtlpTag)
            },
            Test / javaOptions ++= Seq(
              "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
              "--add-opens=java.base/java.lang=ALL-UNNAMED",
              "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
              "--add-opens=java.base/java.util=ALL-UNNAMED",
              "--add-opens=java.base/java.nio=ALL-UNNAMED",
            ),
          )

        lazy val profiler = (project in file("profiler"))
          .settings(
            name := "otel-spark-profiler",
            scalaVersion := "2.13.15",
            // ap-loader-all bundles async-profiler native binaries for linux-x64/arm64, macos
            libraryDependencies ++= Seq(
              "me.bechberger" % "ap-loader-all" % "4.0-10",
              "org.scalatest" %% "scalatest"    % "3.2.19" % Test,
            ),
            assembly / assemblyJarName := "otel-spark-profiler.jar",
            Compile / packageOptions += Package.ManifestAttributes(
              "Premain-Class" -> "com.databrickslabs.otel.profiler.ProfilingAgent",
            ),
            assembly / assemblyShadeRules := Seq(
              ShadeRule.rename("me.bechberger.**" -> "com.databrickslabs.otel.shaded.bechberger.@1").inAll,
              ShadeRule.rename("one.profiler.**"  -> "com.databrickslabs.otel.shaded.one.profiler.@1").inAll,
              ShadeRule.rename("one.jfr.**"       -> "com.databrickslabs.otel.shaded.one.jfr.@1").inAll,
              ShadeRule.rename("one.convert.**"   -> "com.databrickslabs.otel.shaded.one.convert.@1").inAll,
            ),
            assembly / assemblyMergeStrategy := {
              case PathList("META-INF", "MANIFEST.MF") => MergeStrategy.discard
              case PathList("META-INF", _*)            => MergeStrategy.discard
              case "module-info.class"                 => MergeStrategy.discard
              case _                                   => MergeStrategy.first
            },
            assembly / assemblyOption ~= { _.withIncludeScala(false) },
            Test / fork := true,
          )
