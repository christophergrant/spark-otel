JVM_DIR ?= jvm
PYTHON_DIR ?= python
PYTHON_TESTPYPI_DIST_DIR ?= dist-fresh-testpypi
SERVERLESS_TESTPYPI_DIST_DIR ?= dist-fresh-testpypi
UV ?= uv
UV_NATIVE_TLS ?= false
BOOTSTRAP_JVM_SCRIPT ?= ./scripts/bootstrap-jvm.sh
JVM_LISTENER_JAR ?= $(JVM_DIR)/target/scala-2.13/otel-spark-listener-assembly.jar
JVM_PROFILER_JAR ?= $(JVM_DIR)/profiler/target/scala-2.13/otel-spark-profiler.jar
LOCAL_OTEL_COMPOSE ?= docker/local-otel/compose.yml
OTEL_ENDPOINT ?= http://127.0.0.1:4318
SPARK_OTEL_PERF_MAX_OVERHEAD_PCT ?= 100
COMPOSE_CMD ?= $(shell if command -v docker >/dev/null 2>&1; then printf 'docker compose'; elif command -v podman >/dev/null 2>&1; then printf 'podman compose'; else printf 'docker compose'; fi)

.PHONY: bootstrap-jvm build test test-all test-jvm test-unit test-python test-integration-local test-integration-databricks test-python-smoke-live test-python-smoke-databricks local-otel-up local-otel-down jvm-local-oss-smoke jvm-local-oss-fidelity jvm-local-perf validate-local-oss-jvm validate-local-oss-e2e validate-release-local validate-release-databricks-classic validate-release-databricks-connect validate-release-databricks-serverless validate-release-databricks-serverless-pure-autostart validate-release-databricks-sdp validate-release-all assembly assembly-jvm assembly-profiler-jvm build-python-dist check-python-dist publish-python-testpypi build-serverless-startup-dist check-serverless-startup-dist publish-serverless-startup-testpypi clean deploy-jar docker-build docker-push

bootstrap-jvm:
	$(BOOTSTRAP_JVM_SCRIPT)

build: bootstrap-jvm
	cd $(JVM_DIR) && sbt compile

test: test-all

test-all: test-jvm test-python

test-jvm: bootstrap-jvm
	cd $(JVM_DIR) && sbt test

test-unit: test-jvm

test-python:
	cd $(PYTHON_DIR) && python -m pytest tests/ -v

test-integration-local: assembly-jvm
	cd $(JVM_DIR) && sbt "testOnly com.databrickslabs.otel.spark.LocalIntegrationSuite com.databrickslabs.otel.spark.OtelExportE2ESuite"
	cd $(PYTHON_DIR) && python -m pytest tests/test_local_integration.py -v

test-integration-databricks: assembly-jvm
	cd $(PYTHON_DIR) && python -m pytest tests/databricks/ -v -m databricks

test-python-smoke-live:
	cd $(PYTHON_DIR) && python -m pytest tests/test_doc_smoke_live.py -v

test-python-smoke-databricks: assembly-jvm
	cd $(PYTHON_DIR) && python -m pytest tests/databricks/test_connect_integration.py tests/databricks/test_python_e2e.py tests/databricks/test_udf_api_e2e.py -v -m databricks

local-otel-up:
	cd docker/local-otel && $(COMPOSE_CMD) -f compose.yml up -d

local-otel-down:
	cd docker/local-otel && $(COMPOSE_CMD) -f compose.yml down

jvm-local-oss-smoke: assembly-jvm
	cd $(JVM_DIR) && SPARK_OTEL_RUN_LOCAL_OTLP_SMOKE=1 OTEL_ENDPOINT=$(OTEL_ENDPOINT) sbt "testOnly com.databrickslabs.otel.spark.LocalOssOtlpSmokeSuite"

jvm-local-oss-fidelity: assembly-jvm
	cd $(JVM_DIR) && SPARK_OTEL_RUN_LOCAL_OTLP_SMOKE=1 OTEL_ENDPOINT=$(OTEL_ENDPOINT) SPARK_OTEL_LOCAL_EXPORT_DIR=$$(pwd)/../docker/local-otel/data/otelcol sbt "testOnly com.databrickslabs.otel.spark.LocalOssOtlpFidelitySuite"

jvm-local-perf:
	cd $(JVM_DIR) && sbt "Test/runMain com.databrickslabs.otel.spark.LocalPerfBench --max-overhead-pct $(SPARK_OTEL_PERF_MAX_OVERHEAD_PCT)"

validate-local-oss-jvm:
	./scripts/run-local-oss-jvm-validation.sh

validate-local-oss-e2e:
	./scripts/run-local-oss-e2e-validation.sh

validate-release-local:
	SPARK_OTEL_RELEASE_MODES=local ./scripts/run-release-validation.sh

validate-release-databricks-classic:
	SPARK_OTEL_RELEASE_MODES=classic ./scripts/run-release-validation.sh

validate-release-databricks-connect:
	SPARK_OTEL_RELEASE_MODES=connect ./scripts/run-release-validation.sh

validate-release-databricks-serverless:
	SPARK_OTEL_RELEASE_MODES=serverless ./scripts/run-release-validation.sh

validate-release-databricks-serverless-pure-autostart:
	SPARK_OTEL_RELEASE_MODES=serverless-pure-autostart ./scripts/run-release-validation.sh

validate-release-databricks-sdp:
	SPARK_OTEL_RELEASE_MODES=sdp ./scripts/run-release-validation.sh

validate-release-all:
	SPARK_OTEL_RELEASE_MODES=local,classic,connect,serverless,serverless-pure-autostart,sdp ./scripts/run-release-validation.sh

assembly: assembly-jvm

assembly-jvm: bootstrap-jvm
	cd $(JVM_DIR) && sbt assembly

assembly-profiler-jvm: bootstrap-jvm
	cd $(JVM_DIR) && sbt profiler/assembly

build-python-dist:
	rm -rf $(PYTHON_DIR)/$(PYTHON_TESTPYPI_DIST_DIR)
	cd $(PYTHON_DIR) && UV_NATIVE_TLS=$(UV_NATIVE_TLS) $(UV) run --no-project --with build --with hatchling python -m build --no-isolation --outdir $(PYTHON_TESTPYPI_DIST_DIR)

check-python-dist:
	cd $(PYTHON_DIR) && UV_NATIVE_TLS=$(UV_NATIVE_TLS) $(UV) run --no-project --with twine python -m twine check $(PYTHON_TESTPYPI_DIST_DIR)/*

publish-python-testpypi: build-python-dist check-python-dist
	@test -n "$$TWINE_PASSWORD" || (echo "Set TWINE_PASSWORD to a TestPyPI API token" && exit 1)
	cd $(PYTHON_DIR) && TWINE_USERNAME="$${TWINE_USERNAME:-__token__}" UV_NATIVE_TLS=$(UV_NATIVE_TLS) $(UV) run --no-project --with twine python -m twine upload --repository-url https://test.pypi.org/legacy/ --skip-existing $(PYTHON_TESTPYPI_DIST_DIR)/*

build-serverless-startup-dist:
	rm -rf $(PYTHON_DIR)/packages/databricks_serverless_startup/$(SERVERLESS_TESTPYPI_DIST_DIR)
	cd $(PYTHON_DIR)/packages/databricks_serverless_startup && UV_NATIVE_TLS=$(UV_NATIVE_TLS) $(UV) run --no-project --with build --with setuptools --with wheel python -m build --no-isolation --outdir $(SERVERLESS_TESTPYPI_DIST_DIR)

check-serverless-startup-dist:
	cd $(PYTHON_DIR)/packages/databricks_serverless_startup && UV_NATIVE_TLS=$(UV_NATIVE_TLS) $(UV) run --no-project --with twine python -m twine check $(SERVERLESS_TESTPYPI_DIST_DIR)/*

publish-serverless-startup-testpypi: build-serverless-startup-dist check-serverless-startup-dist
	@test -n "$$TWINE_PASSWORD" || (echo "Set TWINE_PASSWORD to a TestPyPI API token" && exit 1)
	cd $(PYTHON_DIR)/packages/databricks_serverless_startup && TWINE_USERNAME="$${TWINE_USERNAME:-__token__}" UV_NATIVE_TLS=$(UV_NATIVE_TLS) $(UV) run --no-project --with twine python -m twine upload --repository-url https://test.pypi.org/legacy/ --skip-existing $(SERVERLESS_TESTPYPI_DIST_DIR)/*

clean:
	cd $(JVM_DIR) && sbt clean

# Upload the fat JAR to a UC volume for cluster use.
# Usage: make deploy-jar VOLUME_PATH=/Volumes/main/otel/jars
deploy-jar: assembly-jvm
	@test -n "$(VOLUME_PATH)" || (echo "Set VOLUME_PATH, e.g. /Volumes/main/otel/jars" && exit 1)
	databricks fs cp $(JVM_LISTENER_JAR) "dbfs:$(VOLUME_PATH)/otel-spark-listener-assembly.jar" --overwrite
	@echo "Uploaded JAR to $(VOLUME_PATH)/otel-spark-listener-assembly.jar"

ECR_REPO ?=
AWS_PROFILE ?=
AWS_REGION ?= us-west-2
ECR_REGISTRY ?= $(firstword $(subst /, ,$(ECR_REPO)))

# Build Docker image with assembly JAR baked in.
docker-build: assembly-jvm
	@test -n "$(ECR_REPO)" || (echo "Set ECR_REPO, e.g. 123456789012.dkr.ecr.$(AWS_REGION).amazonaws.com/spark-otel" && exit 1)
	cp $(JVM_LISTENER_JAR) docker/
	podman build -t $(ECR_REPO):latest docker/

# Push Docker image to ECR.
docker-push:
	@test -n "$(ECR_REPO)" || (echo "Set ECR_REPO before pushing" && exit 1)
	@test -n "$(AWS_PROFILE)" || (echo "Set AWS_PROFILE before pushing" && exit 1)
	aws ecr get-login-password --region $(AWS_REGION) --profile $(AWS_PROFILE) | podman login --username AWS --password-stdin $(ECR_REGISTRY)
	podman push $(ECR_REPO):latest
