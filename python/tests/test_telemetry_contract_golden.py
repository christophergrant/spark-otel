import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pyspark_otel.auto as auto_mod
from pyspark_otel._streaming_metrics import _StreamingMetricsRecorder
from pyspark_otel.config import OtelAuthConfig, OtelConfig
from pyspark_otel.log_export import _resource_formatter
from pyspark_otel.sdp.handler import _event_log_record
from pyspark_otel.validation import validate_config
from tests.fakes import FakeTaggedSparkSession

GOLDEN_PATH = Path(__file__).parent / "golden" / "telemetry_contract.json"


def test_golden_telemetry_contract(monkeypatch, otel_env):
    expected = json.loads(GOLDEN_PATH.read_text())

    actual = {
        "schema_version": 1,
        "auto_sql_span": _auto_sql_span_contract(monkeypatch, otel_env),
        "log_export_volume_record": _log_export_volume_record_contract(),
        "sdp_event_log": _sdp_event_log_contract(),
        "streaming_metrics": _streaming_metrics_contract(),
        "validation_no_endpoint": _validation_no_endpoint_contract(),
    }

    assert actual == expected


def _auto_sql_span_contract(monkeypatch, otel_env):
    monkeypatch.setattr(auto_mod, "_configure_providers_for_instrumentation", lambda *args, **kwargs: None)
    spark = FakeTaggedSparkSession()
    auto_mod.instrument(spark, config=OtelConfig(auth=OtelAuthConfig(mode="none")), create_spans=True)
    try:
        spark.sql("SELECT 1 AS value")
        span = otel_env.get_finished_spans()[0]
        return {
            "name": span.name,
            "attributes": dict(sorted(span.attributes.items())),
        }
    finally:
        auto_mod.uninstrument(spark)


def _log_export_volume_record_contract():
    record = logging.makeLogRecord(
        {
            "name": "customer.job",
            "msg": "job failed",
            "levelno": logging.ERROR,
            "levelname": "ERROR",
            "pathname": "job.py",
            "funcName": "main",
            "lineno": 42,
            "process": 123,
            "thread": 456,
            "threadName": "MainThread",
            "created": 1.0,
        }
    )
    payload = _resource_formatter({"service.name": "spark-test"})(record)
    return {
        "severity_text": payload["severity_text"],
        "severity_number": payload["severity_number"],
        "body": payload["body"],
        "attributes": dict(sorted(payload["attributes"].items())),
        "trace_id": payload["trace_id"],
        "span_id": payload["span_id"],
        "trace_flags": payload["trace_flags"],
        "resource": dict(sorted(payload["resource"].items())),
    }


def _sdp_event_log_contract():
    record = _event_log_record(
        {
            "event_type": "flow_progress",
            "timestamp": "2024-01-15T10:00:00.000Z",
            "level": "ERROR",
            "origin": {
                "pipeline_id": "pipe-abc",
                "pipeline_name": "orders-pipeline",
                "update_id": "upd-1",
                "flow_name": "catalog.schema.flow",
            },
        }
    )
    return {
        "severity_text": record.severity_text,
        "attributes": dict(sorted(record.attributes.items())),
    }


def _streaming_metrics_contract():
    meter = _FakeMeter()
    recorder = _StreamingMetricsRecorder(meter)
    recorder.record(
        SimpleNamespace(
            id="query-1",
            runId="run-1",
            name="orders",
            batchDuration=1200,
            inputRowsPerSecond=12.5,
            processedRowsPerSecond=11.0,
            timestamp="2024-01-15T10:00:10Z",
            eventTime={"watermark": "2024-01-15T10:00:04Z"},
            sources=[
                SimpleNamespace(
                    description="KafkaV2[Subscribe[orders]]",
                    numInputRows=15,
                    inputRowsPerSecond=12.5,
                    endOffset='{"orders":{"0":15}}',
                    latestOffset='{"orders":{"0":19}}',
                )
            ],
            sink=SimpleNamespace(description="MemorySink", numOutputRows=15),
            stateOperators=[
                SimpleNamespace(
                    memoryUsedBytes=1024,
                    numRowsTotal=20,
                    numRowsUpdated=5,
                    numRowsDroppedByWatermark=2,
                )
            ],
            observedMetrics={},
        )
    )
    return {
        "gauge_names": sorted(meter.gauges),
        "histogram_records": _records_by_name(meter.histograms),
        "counter_records": _records_by_name(meter.counters),
    }


def _validation_no_endpoint_contract():
    result = validate_config(config=OtelConfig(auth=OtelAuthConfig(mode="none")))
    return {
        "ok": result.ok,
        "endpoint": result.endpoint,
        "auth_ok": result.auth_ok,
        "endpoint_ok": result.endpoint_ok,
        "tables": result.tables,
        "errors": result.errors,
    }


def _records_by_name(instruments):
    return {
        name: [
            {
                "value": value,
                "attributes": dict(sorted(attributes.items())),
            }
            for value, attributes in instrument.records
        ]
        for name, instrument in sorted(instruments.items())
        if instrument.records
    }


class _FakeInstrument:
    def __init__(self):
        self.records = []

    def add(self, value, attributes=None):
        self.records.append((value, dict(attributes or {})))

    def record(self, value, attributes=None):
        self.records.append((float(value), dict(attributes or {})))


class _FakeMeter:
    def __init__(self):
        self.gauges = {}
        self.counters = {}
        self.histograms = {}

    def create_observable_gauge(self, name, **kwargs):
        self.gauges[name] = kwargs["callbacks"][0]
        return object()

    def create_counter(self, name, **_kwargs):
        self.counters[name] = _FakeInstrument()
        return self.counters[name]

    def create_histogram(self, name, **_kwargs):
        self.histograms[name] = _FakeInstrument()
        return self.histograms[name]
