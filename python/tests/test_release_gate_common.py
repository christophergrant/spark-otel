"""Unit tests for the serverless release-gate helpers."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pyspark_otel.log_export as log_export_mod
import pyspark_otel.metric_export as metric_export_mod
import pyspark_otel.trace_export as trace_export_mod

_MODULE_PATH = (
    Path(__file__).resolve().parents[1] / "release_gate" / "src" / "gate_common.py"
)
_SPEC = importlib.util.spec_from_file_location("release_gate_common", _MODULE_PATH)
assert _SPEC is not None and _SPEC.loader is not None
gate_common = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate_common
_SPEC.loader.exec_module(gate_common)


class _FakeRow:
    def __init__(self, **values):
        self._values = values

    def asDict(self):
        return dict(self._values)


class _FakeQuery:
    def __init__(self, row):
        self._row = row

    def collect(self):
        return [self._row]


class _FakeSpark:
    def __init__(self, counts):
        self._counts = list(counts)
        self.queries = []

    def sql(self, query):
        self.queries.append(query)
        value = self._counts.pop(0) if self._counts else 0
        return _FakeQuery(_FakeRow(rows=value))


def test_config_from_mapping_uses_release_gate_defaults():
    config = gate_common.config_from_mapping({"release_id": "gate-123"})

    assert config.catalog == "main"
    assert config.schema == "otel_release_gate"
    assert config.traces_table == "otel_spans_release_gate_v2"
    assert config.logs_table == "otel_logs_release_gate_v2"
    assert config.metrics_table == "otel_metrics_release_gate_v2"
    assert config.release_id == "gate-123"
    assert config.cleanup_on_success is False
    assert config.external_endpoint == ""
    assert config.external_protocol == "http/protobuf"
    assert config.cloudwatch_service_credential == ""
    assert config.cloudwatch_region == "us-west-2"
    assert config.cloudwatch_log_group == "/databricks/pyspark-otel/aws-sandbox"
    assert config.cloudwatch_log_stream == "release-gate-gate-123"


def test_build_markers_sanitizes_metric_suffix():
    config = gate_common.config_from_mapping({"release_id": "rc-1.2.3"})

    markers = gate_common.build_markers(config, "manual_export")

    assert markers.service_name == "pyspark-otel-release-gate-manual_export-rc-1.2.3"
    assert markers.trace_name == "release.gate.manual_export.trace.rc-1.2.3"
    assert markers.counter_name == "release_gate_manual_export_rc_1_2_3"


class _FakeConfGetter:
    def __init__(self, values):
        self._values = values

    def get(self, key):
        if key not in self._values:
            raise KeyError(key)
        return self._values[key]


class _FakeSparkWithConf:
    def __init__(self, values):
        self.conf = _FakeConfGetter(values)


class _FakeTraceProvider:
    def __init__(self):
        self.processors = []

    def add_span_processor(self, processor):
        self.processors.append(processor)


class _FakeLogProvider:
    def __init__(self):
        self.processors = []

    def add_log_record_processor(self, processor):
        self.processors.append(processor)


class _FakeMetricReader:
    def __init__(self, exporter):
        self._exporter = exporter


class _FakeMetricProvider:
    def __init__(self, *readers):
        self._sdk_config = type("_SdkConfig", (), {"metric_readers": readers})()


class _FakeExporter:
    def __init__(self, label):
        self.label = label
        self.shutdown_calls = 0

    def export(self, *_args, **_kwargs):
        return object()

    def shutdown(self, *_args, **_kwargs):
        self.shutdown_calls += 1
        return True


def test_resolve_gate_endpoint_prefers_workspace_url(monkeypatch):
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    spark = _FakeSparkWithConf({"spark.databricks.workspaceUrl": "https://example.cloud.databricks.com"})

    endpoint = gate_common.resolve_gate_endpoint(spark)

    assert endpoint == "https://example.cloud.databricks.com/api/2.0/otel"


def test_install_external_fanout_returns_disabled_without_endpoint():
    result = gate_common.install_external_fanout(
        config=type("_Config", (), {"transport": object()})(),
        external_endpoint="",
        external_protocol="grpc",
    )

    assert result["enabled"] is False
    assert result["external_protocol_requested"] == "grpc"
    assert result["trace_provider_count"] == 0


def test_install_external_fanout_patches_active_providers(monkeypatch):
    built = []

    def fake_build_otlp_exporter(
        signal_name,
        endpoint,
        protocol,
        headers,
        *,
        transport,
        endpoint_is_signal_specific=False,
    ):
        built.append((signal_name, endpoint, protocol, dict(headers), transport))
        return _FakeExporter(f"{signal_name}:{protocol}"), endpoint

    trace_provider = _FakeTraceProvider()
    log_provider = _FakeLogProvider()
    metric_reader = _FakeMetricReader(_FakeExporter("primary-metric"))
    metric_provider = _FakeMetricProvider(metric_reader)

    monkeypatch.setattr(trace_export_mod, "_tracer_provider", trace_provider, raising=False)
    monkeypatch.setattr(log_export_mod, "_logger_provider", log_provider, raising=False)
    monkeypatch.setattr(metric_export_mod, "_meter_provider", metric_provider, raising=False)

    import pyspark_otel._export_common as export_common

    monkeypatch.setattr(export_common, "build_otlp_exporter", fake_build_otlp_exporter)

    result = gate_common.install_external_fanout(
        config=type("_Config", (), {"transport": object()})(),
        external_endpoint="https://collector.example.com",
        external_protocol="http/protobuf",
    )

    assert result["enabled"] is True
    assert result["trace_provider_count"] == 1
    assert result["log_provider_count"] == 1
    assert result["metric_reader_count"] == 1
    assert len(trace_provider.processors) == 1
    assert len(log_provider.processors) == 1
    assert isinstance(metric_reader._exporter, gate_common._FanoutMetricExporter)
    assert ("traces", "https://collector.example.com", "http/protobuf", {}, built[0][4]) in built


def test_scalar_count_builds_expected_sql():
    spark = _FakeSpark([3])

    count = gate_common.scalar_count(
        spark,
        table="main.otel_release_gate.otel_spans_release_gate_v2",
        service_name="svc",
        predicate_sql="name = 'marker'",
        start_time_seconds=10.0,
    )

    assert count == 3
    assert "SELECT COUNT(*) AS rows FROM main.otel_release_gate.otel_spans_release_gate_v2" in spark.queries[0]
    assert "service_name = 'svc'" in spark.queries[0]
    assert "name = 'marker'" in spark.queries[0]
    assert "time >= TIMESTAMP" in spark.queries[0]


def test_assert_markers_persisted_checks_serverless_and_job_resource_rows():
    config = gate_common.config_from_mapping(
        {
            "catalog": "main",
            "schema": "otel_release_gate",
            "release_id": "gate_456",
            "verify_timeout_seconds": "1",
            "verify_poll_seconds": "0.01",
        }
    )
    markers = gate_common.build_markers(config, "autostart")
    spark = _FakeSpark([1, 1, 1, 1, 1, 1, 1])

    persisted = gate_common.assert_markers_persisted(
        spark,
        config,
        markers,
        start_time_seconds=None,
        require_serverless_resource=True,
        require_job_metadata=True,
    )

    assert persisted["traces"] == 1
    assert persisted["spark_traces"] == 1
    assert persisted["logs"] == 1
    assert persisted["metrics"] == 1
    assert persisted["serverless_resource_rows"] == 1
    assert persisted["job_resource_rows"] == 1
    assert persisted["job_run_resource_rows"] == 1
    assert any(
        "variant_get(resource.attributes, '$[\"databricks.compute.type\"]', 'STRING') = 'serverless'" in q
        for q in spark.queries
    )
    assert any("trace_id IS NOT NULL AND trace_id <> ''" in q for q in spark.queries)
    assert any("span_id IS NOT NULL AND span_id <> ''" in q for q in spark.queries)
    assert any("CAST(body AS STRING) LIKE" in q and "trace_id IS NOT NULL" in q for q in spark.queries)
    assert any("`sum`.value >= 1" in q for q in spark.queries)
    assert any(
        "name = 'release.gate.autostart.trace.gate_456' "
        "AND trace_id IS NOT NULL AND trace_id <> '' "
        "AND span_id IS NOT NULL AND span_id <> '' "
        "AND variant_get(resource.attributes, '$[\"databricks.job.id\"]', 'STRING') IS NOT NULL" in q
        for q in spark.queries
    )
    assert any(
        "variant_get(resource.attributes, '$[\"databricks.job.run.id\"]', 'STRING') IS NOT NULL" in q
        for q in spark.queries
    )


def test_assert_sdp_markers_persisted_checks_sdp_spans_logs_metrics_and_resource():
    config = gate_common.config_from_mapping(
        {
            "catalog": "main",
            "schema": "otel_release_gate",
            "release_id": "gate_789",
            "verify_timeout_seconds": "1",
            "verify_poll_seconds": "0.01",
        }
    )
    markers = gate_common.build_markers(config, "sdp_python")
    spark = _FakeSpark([1, 1, 1, 1, 1, 1])

    persisted = gate_common.assert_sdp_markers_persisted(
        spark,
        config,
        markers,
        update_id="sdp-python-gate_789",
        flow_name="main.otel_release_gate.sdp_python_flow_gate_789",
        pipeline_id="release-gate-pipeline-sdp_python_gate_789",
        start_time_seconds=None,
        require_serverless_resource=True,
    )

    assert persisted["sdp_update_traces"] == 1
    assert persisted["sdp_flow_traces"] == 1
    assert persisted["sdp_event_logs"] == 1
    assert persisted["sdp_output_row_metrics"] == 1
    assert persisted["sdp_update_duration_metrics"] == 1
    assert persisted["serverless_resource_rows"] == 1
    assert any("name = 'sdp.pipeline.update'" in q for q in spark.queries)
    assert any("name = 'sdp.flow.main.otel_release_gate.sdp_python_flow_gate_789'" in q for q in spark.queries)
    assert any(
        "variant_get(attributes, '$[\"sdp.update.id\"]', 'STRING') = 'sdp-python-gate_789'" in q
        for q in spark.queries
    )
    assert any(
        "variant_get(attributes, '$[\"sdp.event.type\"]', 'STRING') = 'flow_progress'" in q
        for q in spark.queries
    )
    assert any("name = 'sdp.flow.output_rows'" in q and "`sum`.value >= 1" in q for q in spark.queries)
    assert any("name = 'sdp.pipeline.update_duration_ms'" in q and "histogram.count >= 1" in q for q in spark.queries)
    assert any(
        "variant_get(resource.attributes, '$[\"databricks.compute.type\"]', 'STRING') = 'serverless'" in q
        for q in spark.queries
    )
