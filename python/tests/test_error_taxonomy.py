from __future__ import annotations

from types import SimpleNamespace

import pytest

from pyspark_otel.error_taxonomy import classify_exception, set_span_error_attributes


class _NamedError(Exception):
    pass


@pytest.mark.parametrize(
    ("exc", "category", "phase", "owner", "retryable"),
    [
        (RuntimeError("invalid token"), "auth", "auth", "user", False),
        (RuntimeError("access denied"), "permission", "authz", "user", False),
        (RuntimeError("deadline_exceeded timeout"), "timeout", "execution", "platform", True),
        (RuntimeError("too many requests rate limit"), "throttle", "execution", "platform", True),
        (RuntimeError("dns connection temporarily unavailable"), "network", "execution", "platform", True),
        (RuntimeError("syntax error unresolved column"), "spark_analysis", "planning", "user", False),
        (RuntimeError("data source path does not exist"), "data_source", "execution", "user", False),
        (RuntimeError("pickle serialization failed"), "serialization", "execution", "user", False),
        (RuntimeError("exporter export failed"), "otel_export", "export", "platform", True),
    ],
)
def test_classify_exception_maps_common_error_categories(exc, category, phase, owner, retryable):
    attrs = classify_exception(exc)

    assert attrs["error.category"] == category
    assert attrs["error.phase"] == phase
    assert attrs["error.owner"] == owner
    assert attrs["error.retryable"] is retryable


def test_classify_exception_handles_none():
    assert classify_exception(None) == {}


def test_classify_exception_reads_spark_error_class_and_sql_state():
    class AnalysisException(Exception):
        __module__ = "pyspark.errors.exceptions.captured"

        def getErrorClass(self):
            return "TABLE_OR_VIEW_NOT_FOUND"

        def getSqlState(self):
            return "42P01"

    attrs = classify_exception(AnalysisException("missing table"))

    assert attrs["error.type"].endswith(".AnalysisException")
    assert attrs["error.category"] == "spark_analysis"
    assert attrs["error.code"] == "TABLE_OR_VIEW_NOT_FOUND"
    assert attrs["error.sql_state"] == "42P01"


def test_classify_exception_falls_back_to_error_attrs_when_getters_fail():
    class FallbackError(Exception):
        error_class = "FALLBACK_CODE"
        sql_state = "HY000"

        def getErrorClass(self):
            raise RuntimeError("getter failed")

        def getSqlState(self):
            raise RuntimeError("getter failed")

    attrs = classify_exception(FallbackError("failed"))

    assert attrs["error.code"] == "FALLBACK_CODE"
    assert attrs["error.sql_state"] == "HY000"
    assert attrs["error.category"] == "unknown"


def test_classify_exception_reads_grpc_status_code_name():
    class GrpcError(Exception):
        def code(self):
            return SimpleNamespace(name="CUSTOM_STATUS")

    attrs = classify_exception(GrpcError("rpc failed"))

    assert attrs["error.category"] == "unknown"
    assert attrs["error.phase"] == "execution"
    assert attrs["error.owner"] == "platform"
    assert attrs["error.grpc_status_code"] == "CUSTOM_STATUS"


def test_classify_exception_ignores_grpc_code_errors():
    class BrokenGrpcError(Exception):
        def code(self):
            raise RuntimeError("code unavailable")

    attrs = classify_exception(BrokenGrpcError("plain failure"))

    assert "error.grpc_status_code" not in attrs
    assert attrs["error.category"] == "unknown"


def test_classify_exception_uses_exception_type_for_user_instrumentation_and_spark_errors():
    class PythonException(Exception):
        __module__ = "pyspark.errors.exceptions.base"

    class InstrumentationError(Exception):
        __module__ = "pyspark_otel.sdp"

    class Py4JJavaError(Exception):
        __module__ = "py4j.protocol"

    assert classify_exception(PythonException("boom"))["error.category"] == "user_code"
    assert classify_exception(InstrumentationError("boom"))["error.category"] == "instrumentation_internal"
    assert classify_exception(Py4JJavaError("boom"))["error.category"] == "spark_runtime"


def test_set_span_error_attributes_uses_bulk_setter_when_available():
    class Span:
        def __init__(self):
            self.attrs = None

        def set_attributes(self, attrs):
            self.attrs = attrs

    span = Span()
    returned = set_span_error_attributes(span, RuntimeError("timeout"))

    assert span.attrs is returned
    assert returned["error.category"] == "timeout"


def test_set_span_error_attributes_falls_back_to_individual_attributes():
    class Span:
        def __init__(self):
            self.attrs = {}

        def set_attribute(self, key, value):
            self.attrs[key] = value

    span = Span()
    returned = set_span_error_attributes(span, RuntimeError("permission denied"))

    assert span.attrs == returned
    assert span.attrs["error.category"] == "permission"


def test_set_span_error_attributes_swallows_span_failures():
    class Span:
        def set_attributes(self, _attrs):
            raise RuntimeError("span closed")

    returned = set_span_error_attributes(Span(), RuntimeError("network unavailable"))

    assert returned["error.category"] == "network"
