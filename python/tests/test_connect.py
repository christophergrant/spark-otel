"""Tests for pyspark_otel.connect — gRPC interceptor."""

import gc
import json
import sys
import weakref
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from opentelemetry import trace
from opentelemetry.trace import SpanKind

import pyspark_otel.connect as connect_mod
from pyspark_otel._export_auth import AuthHeaderProvider as _AuthHeaderProvider
from pyspark_otel._export_auth import acquire_oauth_token as _acquire_oauth_token
from pyspark_otel._export_auth import sdk_auth_headers as _sdk_auth_headers
from pyspark_otel.config import conf_get
from pyspark_otel.connect import (
    ConnectInterceptor,
    _request_attrs,
    _short_method,
    _TracedResponseIterator,
)
from pyspark_otel.resource import DatabricksResourceDetector
from pyspark_otel.telemetry_schema import TELEMETRY_SCHEMA_URL


@pytest.fixture(autouse=True)
def reset_connect():
    connect_mod._reset()
    yield
    connect_mod._reset()


class TestShortMethod:
    @pytest.mark.parametrize(
        ("method", "expected"),
        [("/spark.connect.SparkConnectService/ExecutePlan", "ExecutePlan"), ("ExecutePlan", "ExecutePlan"),
         (None, "unknown"), ("", "unknown")],
    )
    def test_short_method(self, method, expected):
        assert _short_method(method) == expected


class TestRequestAttrs:
    def test_extracts_all_fields(self):
        req = _make_request(
            session_id="sess-123",
            operation_id="op-456",
            tags=["tag1", "traceparent:00-aabb-ccdd-01"],
            client_type="pyspark",
        )

        attrs = _request_attrs(req, "ExecutePlan", "/spark.connect.SparkConnectService/ExecutePlan")
        assert attrs["spark.connect.session_id"] == "sess-123"
        assert attrs["spark.connect.operation_id"] == "op-456"
        assert attrs["spark.connect.client_type"] == "pyspark"

    def test_empty_fields(self):
        assert _request_attrs(_make_request(), "X") == {}


class TestConnectInterceptor:
    def test_passes_through_non_execute(self):
        interceptor = ConnectInterceptor()
        cont = MagicMock(return_value="raw")
        assert interceptor.intercept_unary_stream(cont, _call_details("/Service/Config"), _make_request()) == "raw"

    def test_wraps_execute_plan(self, otel_env):
        tracer = trace.get_tracer("test")
        interceptor = ConnectInterceptor(tracer)
        req = _make_request(session_id="s", operation_id="o")
        cont = MagicMock(return_value=FakeGrpcIter([_make_response(op_id="o", resp_type="result_complete")]))
        result = interceptor.intercept_unary_stream(cont, _call_details("/Service/ExecutePlan"), req)
        assert isinstance(result, _TracedResponseIterator)
        list(result)

        spans = otel_env.get_finished_spans()
        span = next(s for s in spans if s.name == "spark.connect.ExecutePlan")
        assert span.kind == SpanKind.CLIENT
        assert span.attributes["spark.connect.session_id"] == "s"
        assert span.attributes["spark.connect.operation_id"] == "o"

    def test_works_without_tracer(self):
        interceptor = ConnectInterceptor(tracer=None)
        cont = MagicMock(return_value=MagicMock())
        result = interceptor.intercept_unary_stream(cont, _call_details("/Service/ExecutePlan"), _make_request())
        assert isinstance(result, _TracedResponseIterator)


class _FakeConnectClient:
    def __init__(self, name):
        self._channel = f"{name}-channel"
        self._stub = f"{name}-stub"

    @property
    def _internal_stub(self):
        return self._stub


def _make_connect_session(name):
    return SimpleNamespace(client=_FakeConnectClient(name))


def _patch_connect_install(monkeypatch):
    call_number = 0

    def intercept_channel(channel, _interceptor):
        nonlocal call_number
        call_number += 1
        return f"intercepted-{call_number}:{channel}"

    grpc_mod = SimpleNamespace(intercept_channel=MagicMock(side_effect=intercept_channel))
    monkeypatch.setattr(connect_mod, "grpc", grpc_mod)

    base_pb2_grpc = ModuleType("pyspark.sql.connect.proto.base_pb2_grpc")
    base_pb2_grpc.SparkConnectServiceStub = MagicMock(
        side_effect=lambda channel: f"stub:{channel}"
    )
    proto_mod = ModuleType("pyspark.sql.connect.proto")
    proto_mod.base_pb2_grpc = base_pb2_grpc
    connect_pkg = ModuleType("pyspark.sql.connect")
    connect_pkg.proto = proto_mod
    sql_mod = ModuleType("pyspark.sql")
    sql_mod.connect = connect_pkg
    pyspark_mod = ModuleType("pyspark")
    pyspark_mod.sql = sql_mod

    monkeypatch.setitem(sys.modules, "pyspark", pyspark_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql.connect", connect_pkg)
    monkeypatch.setitem(sys.modules, "pyspark.sql.connect.proto", proto_mod)
    monkeypatch.setitem(
        sys.modules,
        "pyspark.sql.connect.proto.base_pb2_grpc",
        base_pb2_grpc,
    )
    return grpc_mod.intercept_channel, base_pb2_grpc.SparkConnectServiceStub


class TestConnectInstallRollback:
    def test_instrument_connect_returns_none_when_client_attrs_are_missing(self):
        spark = MagicMock()
        spark.client = SimpleNamespace(_channel=object())

        result = connect_mod.instrument_connect(spark)

        assert result is None
        assert connect_mod._session_states == {}


class TestConnectSessionState:
    def test_instruments_multiple_clients_and_uninstalls_one(self, monkeypatch):
        intercept_channel, _stub_factory = _patch_connect_install(monkeypatch)
        spark_a = _make_connect_session("a")
        spark_b = _make_connect_session("b")
        original_a_channel = spark_a.client._channel
        original_a_stub = spark_a.client._stub
        original_b_channel = spark_b.client._channel
        original_b_stub = spark_b.client._stub

        interceptor_a = connect_mod.instrument_connect(spark_a)
        assert interceptor_a is not None
        assert connect_mod.instrument_connect(spark_a) is None
        assert intercept_channel.call_count == 1
        assert len(connect_mod._session_states) == 1

        interceptor_b = connect_mod.instrument_connect(spark_b)
        assert interceptor_b is not None
        assert len(connect_mod._session_states) == 2
        b_intercepted_channel = spark_b.client._channel
        b_intercepted_stub = spark_b.client._stub

        connect_mod.uninstrument_connect(spark_a)

        assert spark_a.client._channel == original_a_channel
        assert spark_a.client._stub == original_a_stub
        assert spark_b.client._channel == b_intercepted_channel
        assert spark_b.client._stub == b_intercepted_stub
        assert len(connect_mod._session_states) == 1
        remaining_state = next(iter(connect_mod._session_states.values()))
        assert remaining_state.original_channel == original_b_channel

        connect_mod.uninstrument_connect(spark_b)

        assert spark_b.client._channel == original_b_channel
        assert spark_b.client._stub == original_b_stub
        assert connect_mod._session_states == {}

    def test_session_state_is_weakly_tracked_by_client(self, monkeypatch):
        _patch_connect_install(monkeypatch)

        class _Client:
            __slots__ = ("_channel", "_stub", "_internal_stub", "__weakref__")

            def __init__(self):
                self._channel = "channel"
                self._stub = "stub"
                self._internal_stub = "internal-stub"

        class _Spark:
            def __init__(self):
                self.client = _Client()

        spark = _Spark()
        client_ref = weakref.ref(spark.client)

        assert connect_mod.instrument_connect(spark) is not None
        assert len(connect_mod._session_states) == 1

        del spark
        gc.collect()

        assert client_ref() is None
        assert len(connect_mod._session_states) == 0

    def test_reinstall_interceptor_only_reinstalls_passed_session(self, monkeypatch):
        intercept_channel, _stub_factory = _patch_connect_install(monkeypatch)
        spark_a = _make_connect_session("a")
        spark_b = _make_connect_session("b")
        original_a_channel = spark_a.client._channel
        original_b_channel = spark_b.client._channel

        connect_mod.instrument_connect(spark_a)
        connect_mod.instrument_connect(spark_b)
        first_a_channel = spark_a.client._channel
        b_intercepted_channel = spark_b.client._channel
        b_intercepted_stub = spark_b.client._stub

        connect_mod.reinstall_interceptor(spark_a)

        assert intercept_channel.call_args_list[-1][0][0] == original_a_channel
        assert spark_a.client._channel != first_a_channel
        assert spark_a.client._stub == f"stub:{spark_a.client._channel}"
        assert spark_b.client._channel == b_intercepted_channel
        assert spark_b.client._stub == b_intercepted_stub
        assert len(connect_mod._session_states) == 2
        assert original_b_channel in {
            state.original_channel for state in connect_mod._session_states.values()
        }

    def test_reset_restores_clients_and_clears_all_session_state(self, monkeypatch):
        _patch_connect_install(monkeypatch)
        spark_a = _make_connect_session("a")
        spark_b = _make_connect_session("b")
        original_a_channel = spark_a.client._channel
        original_a_stub = spark_a.client._stub
        original_b_channel = spark_b.client._channel
        original_b_stub = spark_b.client._stub
        connect_mod.instrument_connect(spark_a)
        connect_mod.instrument_connect(spark_b)

        connect_mod._reset()

        assert spark_a.client._channel == original_a_channel
        assert spark_a.client._stub == original_a_stub
        assert spark_b.client._channel == original_b_channel
        assert spark_b.client._stub == original_b_stub
        assert connect_mod._session_states == {}

    def test_reset_keeps_session_state_when_restore_fails(self, monkeypatch):
        _patch_connect_install(monkeypatch)
        spark = _make_connect_session("a")
        connect_mod.instrument_connect(spark)

        monkeypatch.setattr(connect_mod, "_restore_client", lambda *_args, **_kwargs: False)

        connect_mod._reset()

        assert len(connect_mod._session_states) == 1


class TestConnectTracerProvider:
    def test_get_tracer_prefers_local_provider_when_global_user_owned(self, monkeypatch):
        local_tracer = object()
        local_provider = MagicMock()
        local_provider.get_tracer.return_value = local_tracer
        global_tracer = object()
        global_get_tracer = MagicMock(return_value=global_tracer)
        global_provider = MagicMock()

        monkeypatch.setattr(connect_mod, "_HAS_OTEL", True)
        monkeypatch.setattr(connect_mod, "get_local_tracer_provider", lambda: local_provider)
        monkeypatch.setattr(connect_mod.trace, "get_tracer", global_get_tracer)
        monkeypatch.setattr(connect_mod.trace, "get_tracer_provider", lambda: global_provider)

        assert connect_mod._get_tracer() is local_tracer
        local_provider.get_tracer.assert_called_once_with(
            "pyspark.otel.connect",
            connect_mod.__version__,
            schema_url=TELEMETRY_SCHEMA_URL,
        )
        global_get_tracer.assert_not_called()

    def test_get_tracer_uses_global_provider_without_local_provider(self, monkeypatch):
        global_tracer = object()
        global_get_tracer = MagicMock(return_value=global_tracer)
        global_provider = MagicMock()

        monkeypatch.setattr(connect_mod, "_HAS_OTEL", True)
        monkeypatch.setattr(connect_mod, "get_local_tracer_provider", lambda: None)
        monkeypatch.setattr(connect_mod.trace, "get_tracer", global_get_tracer)
        monkeypatch.setattr(connect_mod.trace, "get_tracer_provider", lambda: global_provider)

        assert connect_mod._get_tracer() is global_tracer
        global_get_tracer.assert_called_once_with(
            "pyspark.otel.connect",
            connect_mod.__version__,
            schema_url=TELEMETRY_SCHEMA_URL,
        )


class FakeGrpcIter:
    def __init__(self, items):
        self._iter = iter(items)
    def __next__(self): return next(self._iter)
    def __iter__(self): return self
    def trailing_metadata(self): return [("x-databricks-operation-id", "op-1")]
    def initial_metadata(self): return [("x-databricks-org-id", "12345")]


class SensitiveMetadataIter(FakeGrpcIter):
    def trailing_metadata(self):
        return [
            ("x-api-key", "secret-key"),
            ("x-databricks-request-id", "request-1"),
            ("x-databricks-token", "secret-token"),
        ]

    def initial_metadata(self):
        return [("authorization", b"Bearer secret-token")]


class FailingIter:
    def __iter__(self): return self
    def __next__(self): raise RuntimeError("connection lost")
    def trailing_metadata(self): return []
    def initial_metadata(self): return []


def _make_request(*, session_id="", operation_id="", tags=None, client_type=""):
    return SimpleNamespace(
        session_id=session_id,
        operation_id=operation_id,
        tags=[] if tags is None else tags,
        client_type=client_type,
    )


def _call_details(method):
    return SimpleNamespace(method=method)


def _make_response(op_id="op-1", resp_type="result_complete", row_count=0):
    resp = MagicMock()
    resp.operation_id = op_id
    resp.server_side_session_id = "server-sess"
    resp.WhichOneof.return_value = resp_type
    resp.HasField.return_value = False
    if resp_type == "arrow_batch":
        resp.arrow_batch.row_count = row_count
    return resp


def _make_progress_response(inflight_tasks):
    resp = _make_response(resp_type="execution_progress")
    resp.server_side_session_id = ""
    resp.execution_progress.num_inflight_tasks = inflight_tasks
    return resp


def _make_metric_response(*, op_id, node_name, metric_name, metric_value):
    resp = _make_response(op_id=op_id)
    resp.server_side_session_id = ""
    resp.HasField.return_value = True

    metric = MagicMock()
    metric.name = node_name
    metric.execution_metrics = {metric_name: MagicMock(value=metric_value)}
    resp.metrics.metrics = [metric]
    return resp


def _traced_response_iterator(responses, span_name, *, iter_cls=FakeGrpcIter, interceptor=None):
    tracer = trace.get_tracer("test")
    interceptor = interceptor or ConnectInterceptor(tracer)
    span = tracer.start_span(span_name)
    traced = _TracedResponseIterator(iter_cls(responses), span, "ExecutePlan", interceptor)
    return traced, interceptor


class TestTracedResponseIterator:
    def test_iterates_and_captures(self, otel_env):
        responses = [
            _make_response(resp_type="arrow_batch", row_count=100),
            _make_response(resp_type="result_complete"),
        ]
        traced, _interceptor = _traced_response_iterator(responses, "test.execute")
        collected = list(traced)
        assert len(collected) == 2

        spans = otel_env.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].attributes["spark.connect.total_rows"] == 100
        assert spans[0].attributes["spark.connect.completed"] is True
        assert spans[0].attributes["spark.connect.response_count"] == 2

    def test_does_not_record_transport_target(self, otel_env):
        tracer = trace.get_tracer("test")
        interceptor = ConnectInterceptor(tracer, server_address="dbc.example.com:443")
        cont = MagicMock(return_value=FakeGrpcIter([_make_response(resp_type="result_complete")]))

        list(interceptor.intercept_unary_stream(cont, _call_details("/Service/ExecutePlan"), _make_request()))

        span = next(s for s in otel_env.get_finished_spans() if s.name == "spark.connect.ExecutePlan")
        assert "server.address" not in span.attributes

    def test_captures_databricks_headers(self, otel_env):
        traced, interceptor = _traced_response_iterator(
            [_make_response(resp_type="result_complete")],
            "test.headers",
        )
        list(traced)

        assert "x-databricks-operation-id" in interceptor.discovered_headers
        assert interceptor.discovered_headers["x-databricks-operation-id"] == "op-1"

    def test_redacts_sensitive_response_metadata(self, otel_env):
        traced, interceptor = _traced_response_iterator(
            [_make_response(resp_type="result_complete")],
            "test.sensitive_headers",
            iter_cls=SensitiveMetadataIter,
        )
        list(traced)

        spans = otel_env.get_finished_spans()
        attrs = spans[0].attributes
        assert "rpc.response.metadata.x-api-key" not in attrs
        assert "rpc.response.metadata.authorization" not in attrs
        assert "rpc.response.metadata.x-databricks-token" not in attrs
        assert "rpc.response.metadata.x-databricks-request-id" not in attrs
        assert interceptor.discovered_headers["x-databricks-request-id"] == "request-1"
        assert "x-databricks-token" not in interceptor.discovered_headers

    def test_handles_error(self, otel_env):
        tracer = trace.get_tracer("test")
        span = tracer.start_span("test.error")
        interceptor = ConnectInterceptor(tracer)

        traced = _TracedResponseIterator(FailingIter(), span, "ExecutePlan", interceptor)
        with pytest.raises(RuntimeError, match="connection lost"):
            next(traced)

        spans = otel_env.get_finished_spans()
        assert len(spans) == 1
        assert "ERROR" in spans[0].status.status_code.name

    def test_response_parse_error_does_not_fail_iteration(self, otel_env):
        resp = _make_response()
        resp.WhichOneof.side_effect = RuntimeError("unexpected response shape")

        traced, _interceptor = _traced_response_iterator([resp], "test.parse_error")

        assert list(traced) == [resp]
        spans = otel_env.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].status.status_code.name != "ERROR"
        assert spans[0].attributes["spark.connect.telemetry_parse_errors"] == 1
        assert any(event.name == "spark.connect.telemetry_parse_error" for event in spans[0].events)

    def test_works_without_span(self):
        interceptor = ConnectInterceptor(tracer=None)
        responses = [_make_response(resp_type="result_complete")]
        traced = _TracedResponseIterator(FakeGrpcIter(responses), None, "ExecutePlan", interceptor)
        collected = list(traced)
        assert len(collected) == 1
        # Should not error despite span=None


class TestConfGet:
    def test_returns_value(self):
        spark = MagicMock()
        spark.conf.get.return_value = "http://localhost:4318"
        assert conf_get(spark, "key") == "http://localhost:4318"

    def test_returns_default(self):
        spark = MagicMock()
        spark.conf.get.side_effect = Exception("nope")
        assert conf_get(spark, "key", "default") == "default"


class TestAuthHeaderProvider:
    def test_auto_prefers_oauth_over_static_token(self):
        spark = MagicMock()
        with patch(
            "pyspark_otel._export_auth.acquire_oauth_token_with_expiry",
            return_value=("oauth-token", 3600),
        ):
            provider = _AuthHeaderProvider(
                spark,
                "https://collector.example.com",
                mode="auto",
                client_id="cid",
                client_secret="csec",
                static_token="static-token",
            )
            headers = provider.headers()
        assert headers["Authorization"] == "Bearer oauth-token"

    @pytest.mark.parametrize(
        ("profile", "static_headers"),
        [
            ("", {"x-scope": "connect"}),
            ("DEFAULT", None),
        ],
    )
    def test_native_mode_uses_endpoint_scoped_sdk_auth_headers(self, profile, static_headers):
        spark = MagicMock()
        with patch(
            "pyspark_otel._export_auth.sdk_auth_headers",
            return_value={"Authorization": "Bearer native-token"},
        ) as mock_sdk_auth:
            provider = _AuthHeaderProvider(
                spark,
                "https://workspace.example.com/api/2.0/otel",
                mode="native",
                static_headers=static_headers,
                databricks_profile=profile,
            )
            headers = provider.headers()

        mock_sdk_auth.assert_called_once_with("https://workspace.example.com/api/2.0/otel", profile=profile)
        assert headers["Authorization"] == "Bearer native-token"
        if static_headers:
            assert headers["x-scope"] == "connect"

    def test_sdk_auth_headers_fall_back_to_databricks_cli_for_selected_profile(self):
        completed = MagicMock()
        completed.returncode = 0
        completed.stdout = json.dumps(
            {
                "token_type": "Bearer",
                "access_token": "cli-token",
            }
        )

        class RaisingConfig:
            def __init__(self, **_kwargs):
                raise RuntimeError("sdk auth failed")

        databricks_mod = ModuleType("databricks")
        sdk_mod = ModuleType("databricks.sdk")
        config_mod = ModuleType("databricks.sdk.config")
        config_mod.Config = RaisingConfig
        sdk_mod.config = config_mod
        databricks_mod.sdk = sdk_mod

        with patch.dict(
            sys.modules,
            {
                "databricks": databricks_mod,
                "databricks.sdk": sdk_mod,
                "databricks.sdk.config": config_mod,
            },
        ):
            with patch("subprocess.run", return_value=completed) as mock_run:
                headers = _sdk_auth_headers(
                    "https://workspace.example.com/api/2.0/otel",
                    profile="DEFAULT",
                )

        assert headers == {"Authorization": "Bearer cli-token"}
        mock_run.assert_called_once_with(
            ["databricks", "auth", "token", "--output", "json", "--profile", "DEFAULT"],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def test_basic_mode_builds_basic_auth_header(self):
        spark = MagicMock()
        provider = _AuthHeaderProvider(
            spark,
            "https://collector.example.com",
            mode="basic",
            basic_username="alice",
            basic_password="secret",
        )
        headers = provider.headers()
        assert headers["Authorization"].startswith("Basic ")

    def test_custom_mode_keeps_only_custom_headers(self):
        spark = MagicMock()
        provider = _AuthHeaderProvider(
            spark,
            "https://collector.example.com",
            mode="custom",
            static_headers={"x-api-key": "abc123"},
            static_token="ignored-token",
        )
        headers = provider.headers()
        assert headers == {"x-api-key": "abc123"}


class _Opt:
    def __init__(self, value):
        self._value = value

    def get(self):
        return self._value


class _DbutilsContext:
    def __init__(
        self,
        *,
        notebook_id,
        notebook_path,
        user_name,
        payload=None,
        safe_payload=None,
        current_run_id="",
    ):
        self._notebook_id = notebook_id
        self._notebook_path = notebook_path
        self._user_name = user_name
        self._payload = payload or {}
        self._safe_payload = safe_payload or {}
        self._current_run_id = current_run_id

    def notebookId(self):
        return _Opt(self._notebook_id)

    def notebookPath(self):
        return _Opt(self._notebook_path)

    def userName(self):
        return _Opt(self._user_name)

    def currentRunId(self):
        return _Opt(self._current_run_id)

    def safeToJson(self):
        return json.dumps(self._safe_payload) if self._safe_payload else ""

    def toJson(self):
        return json.dumps(self._payload) if self._payload else ""


class _NotebookAccessor:
    def __init__(self, ctx):
        self._ctx = ctx
        self.entry_point = self

    def getDbutils(self):
        return self

    def notebook(self):
        return self

    def getContext(self):
        return self._ctx


class _FakeDbutils:
    def __init__(self, ctx):
        self.notebook = _NotebookAccessor(ctx)


def _install_dbutils_context(monkeypatch, ctx):
    monkeypatch.setitem(sys.modules, "dbruntime", SimpleNamespace(UserNamespaceInitializer=object))
    monkeypatch.setitem(
        sys.modules,
        "IPython",
        SimpleNamespace(get_ipython=lambda: SimpleNamespace(user_ns={"dbutils": _FakeDbutils(ctx)})),
    )


def _release_gate_notebook_path(task_name):
    return (
        "/Users/user@example.com/.bundle/"
        f"pyspark-otel-serverless-release-gate/dev/files/src/{task_name}"
    )


def _assert_attr_subset(attrs, expected):
    assert {key: attrs.get(key) for key in expected} == expected


class TestDatabricksResourceAttrs:
    class _ClassicSparkWithFailingClient:
        def __init__(self, values):
            self.conf = MagicMock()

            def _get(key):
                if key in values:
                    return values[key]
                raise Exception("not set")

            self.conf.get.side_effect = _get
            self.sparkContext = MagicMock()

        @property
        def client(self):
            raise RuntimeError("SparkSession.client is only supported with Spark Connect")

    def _make_spark(self, values):
        spark = MagicMock()

        def _get(key):
            if key in values:
                return values[key]
            raise Exception("not set")

        spark.conf.get.side_effect = _get
        return spark

    def _make_connect_spark(self, values, *, session_id="", serverless=False):
        spark = self._make_spark(values)
        spark.sparkContext = MagicMock()
        spark.client = MagicMock()
        spark.client._channel = MagicMock()
        if session_id:
            spark.client._session_id = session_id
        if serverless:
            spark.client._builder = MagicMock()
            spark.client._builder._serverless = True
            spark.client._channel._channel = MagicMock()
            spark.client._channel._channel._channel_key = MagicMock()
            spark.client._channel._channel._channel_key.options = (
                ("x-databricks-session-id", "session-123"),
            )
        return spark

    def _detect_with_dbutils_context(self, monkeypatch, ctx, values=None):
        _install_dbutils_context(monkeypatch, ctx)
        spark = self._make_connect_spark(values or {})
        return DatabricksResourceDetector(spark).detect_attributes()

    def test_collects_job_and_task_run_ids_from_spark_conf(self):
        spark = self._make_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.databricks.clusterUsageTags.clusterId": "abc",
                "spark.databricks.clusterUsageTags.jobId": "185210384266982",
                "spark.databricks.clusterUsageTags.jobRunId": "389840932674067",
                "spark.databricks.clusterUsageTags.taskRunId": "173204501561778",
                "spark.databricks.clusterUsageTags.taskKey": "connect_standard",
                "spark.app.name": "benchmark-connect",
                "spark.app.id": "app-20260318-0001",
            }
        )

        attrs = DatabricksResourceDetector(spark).detect_attributes()
        _assert_attr_subset(
            attrs,
            {
                "databricks.workspace.id": "12345", "databricks.cluster.id": "abc",
                "databricks.job.id": "185210384266982", "databricks.job.run.id": "389840932674067",
                "databricks.job.run.task.id": "173204501561778",
                "databricks.job.task.key": "connect_standard",
                "spark.app.name": "benchmark-connect", "spark.app.id": "app-20260318-0001",
            },
        )

    @pytest.mark.parametrize(
        ("spark_user", "expected_user"),
        [("alice@example.com", "alice@example.com"), (12345, None)],
    )
    def test_collects_classic_spark_user_from_spark_context(self, spark_user, expected_user):
        spark = self._make_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
            }
        )
        spark.sparkContext.sparkUser.return_value = spark_user

        attrs = DatabricksResourceDetector(spark).detect_attributes()
        if expected_user is None:
            assert "spark.user" not in attrs
        else:
            assert attrs["spark.user"] == expected_user

    def test_uses_connect_session_id_as_spark_app_id_when_conf_missing(self):
        spark = self._make_connect_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.app.name": "serverless-bench",
            },
            session_id="session-abc123",
        )

        attrs = DatabricksResourceDetector(spark).detect_attributes()

        assert attrs["spark.app.name"] == "serverless-bench"
        assert attrs["spark.app.id"] == "session-abc123"

    def test_classic_detection_tolerates_throwing_connect_client_property(self):
        spark = self._ClassicSparkWithFailingClient(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.databricks.clusterUsageTags.clusterId": "abc",
            }
        )
        spark.sparkContext.sparkUser.return_value = "alice@example.com"

        attrs = DatabricksResourceDetector(spark).detect_attributes()

        _assert_attr_subset(
            attrs,
            {
                "databricks.workspace.id": "12345", "databricks.cluster.id": "abc",
                "spark.user": "alice@example.com",
            },
        )

    def test_falls_back_to_env_for_job_and_task_run_ids(self):
        spark = self._make_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.databricks.clusterUsageTags.clusterId": "abc",
            }
        )
        with patch.dict(
            "os.environ",
            {
                "DATABRICKS_JOB_RUN_ID": "run-from-env",
                "DATABRICKS_JOB_RUN_TASK_ID": "task-run-from-env",
                "DATABRICKS_TASK_KEY": "task-key-from-env",
            },
            clear=False,
        ):
            attrs = DatabricksResourceDetector(spark).detect_attributes()

        _assert_attr_subset(
            attrs,
            {
                "databricks.job.run.id": "run-from-env",
                "databricks.job.run.task.id": "task-run-from-env",
                "databricks.job.task.key": "task-key-from-env",
            },
        )

    @pytest.mark.parametrize(
        ("job_id", "expected_run_id"),
        [
            ("388103967174108", "468584155497532"),
            ("999999", None),
        ],
    )
    def test_cluster_name_job_run_id_fallback_requires_matching_job_id(self, job_id, expected_run_id):
        spark = self._make_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.databricks.clusterUsageTags.clusterId": "abc",
                "spark.databricks.clusterUsageTags.jobId": job_id,
                "spark.databricks.clusterUsageTags.clusterName": "job-388103967174108-run-468584155497532",
            }
        )

        attrs = DatabricksResourceDetector(spark).detect_attributes()

        if expected_run_id is None:
            assert "databricks.job.run.id" not in attrs
        else:
            assert attrs["databricks.job.run.id"] == expected_run_id
            assert "databricks.job.run.task.id" not in attrs

    @pytest.mark.parametrize(
        ("extra_conf", "expected_compute", "expected_surface"),
        [
            ({"spark.databricks.clusterUsageTags.clusterSource": "JOB"}, "job_cluster", "classic"),
            ({"spark.databricks.clusterUsageTags.clusterSource": "UI"}, "interactive", "classic"),
            (
                {
                    "spark.databricks.clusterUsageTags.clusterSource": "JOB",
                    "pipelines.id": "abc-123",
                },
                "dlt_pipeline",
                "sdp",
            ),
            ({"spark.databricks.clusterUsageTags.clusterSource": "SERVERLESS"}, "serverless", "serverless"),
            ({"spark.databricks.clusterUsageTags.jobId": "185210384266982"}, "job_cluster", "classic"),
            ({}, "unknown", "spark_connect"),
        ],
    )
    def test_compute_type_from_runtime_signals(self, extra_conf, expected_compute, expected_surface):
        spark = self._make_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.databricks.clusterUsageTags.clusterId": "abc",
                **extra_conf,
            }
        )
        attrs = DatabricksResourceDetector(spark).detect_attributes()
        assert attrs["databricks.compute.type"] == expected_compute
        if expected_surface is None:
            assert "databricks.surface" not in attrs
        else:
            assert attrs["databricks.surface"] == expected_surface

    def test_compute_type_serverless_from_connect_session_without_cluster_source(self):
        spark = self._make_connect_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.databricks.clusterUsageTags.clusterId": "abc",
            },
            serverless=True,
        )

        attrs = DatabricksResourceDetector(spark).detect_attributes()

        assert attrs["databricks.compute.type"] == "serverless"
        assert attrs["databricks.surface"] == "serverless"
        assert "databricks.is.serverless" not in attrs

    @pytest.mark.parametrize(
        "extra_conf",
        [
            {},
            {"spark.databricks.clusterUsageTags.jobId": "185210384266982"},
        ],
    )
    def test_compute_type_serverless_from_connect_notebook_shape(self, monkeypatch, extra_conf):
        spark = self._make_connect_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.databricks.clusterUsageTags.clusterId": "abc",
                **extra_conf,
            }
        )

        def _set_notebook_context(_self, attrs):
            attrs["databricks.notebook.id"] = "987654321"

        monkeypatch.setattr(
            DatabricksResourceDetector,
            "_detect_notebook_context",
            _set_notebook_context,
        )

        attrs = DatabricksResourceDetector(spark).detect_attributes()

        assert attrs["databricks.compute.type"] == "serverless"
        assert "databricks.is.serverless" not in attrs

    def test_compute_type_unknown_for_connect_without_serverless_signals(self):
        spark = self._make_connect_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.databricks.clusterUsageTags.clusterId": "abc",
                "spark.databricks.clusterUsageTags.clusterName": "interactive-dev",
            }
        )

        attrs = DatabricksResourceDetector(spark).detect_attributes()

        assert attrs["databricks.compute.type"] == "unknown"
        assert "databricks.is.serverless" not in attrs

    def test_idempotency_token_env_fallback_for_job_run_id(self):
        spark = self._make_spark(
            {
                "spark.databricks.clusterUsageTags.orgId": "12345",
                "spark.databricks.clusterUsageTags.clusterId": "abc",
            }
        )
        with patch.dict(
            "os.environ",
            {"DATABRICKS_IDEMPOTENCY_TOKEN": "idem-token-123"},
            clear=False,
        ):
            attrs = DatabricksResourceDetector(spark).detect_attributes()
        assert attrs["databricks.job.run.id"] == "idem-token-123"

    def test_collects_job_metadata_from_dbutils_context_json(self, monkeypatch):
        attrs = self._detect_with_dbutils_context(
            monkeypatch,
            _DbutilsContext(
                notebook_id="987654321",
                notebook_path="/Repos/example/release-gate",
                user_name="alice@example.com",
                payload={
                    "tags": {
                        "orgId": "1444828305810485",
                        "jobId": "1083293807084914",
                        "multitaskParentRunId": "940703603291591",
                        "runId": "12426152147396",
                        "taskKey": "manual_export",
                        "jobClusterType": "serverless",
                    },
                    "extraContext": {
                        "notebook_path": "/Workspace/Users/user@example.com/.bundle/release_gate",
                    },
                },
            ),
            {"spark.databricks.clusterUsageTags.clusterId": "abc"},
        )

        _assert_attr_subset(
            attrs,
            {
                "databricks.workspace.id": "1444828305810485",
                "databricks.job.id": "1083293807084914", "databricks.job.run.id": "940703603291591",
                "databricks.job.run.task.id": "12426152147396",
                "databricks.job.task.key": "manual_export",
                "databricks.notebook.id": "987654321", "databricks.notebook.name": "/Repos/example/release-gate",
                "databricks.user": "alice@example.com", "databricks.compute.type": "serverless",
            },
        )

    def test_merges_safe_and_full_context_json_for_job_run_metadata(self, monkeypatch):
        attrs = self._detect_with_dbutils_context(
            monkeypatch,
            _DbutilsContext(
                notebook_id="1159599290225695",
                notebook_path=_release_gate_notebook_path("01_manual_export"),
                user_name="user@example.com",
                safe_payload={
                    "attributes": {
                        "clusterId": "0331-060130-qav5mqst-v2n",
                        "jobId": "1083293807084914",
                        "multitaskParentRunId": "720929496670727",
                        "runId": "761807237926641",
                        "taskKey": "manual_export",
                        "jobClusterType": "serverless",
                    }
                },
                payload={"tags": {"orgId": "1444828305810485"}},
            ),
        )

        _assert_attr_subset(
            attrs,
            {
                "databricks.workspace.id": "1444828305810485",
                "databricks.cluster.id": "0331-060130-qav5mqst-v2n",
                "databricks.job.id": "1083293807084914", "databricks.job.run.id": "720929496670727",
                "databricks.job.run.task.id": "761807237926641",
                "databricks.job.task.key": "manual_export", "databricks.compute.type": "serverless",
            },
        )

    @pytest.mark.parametrize(
        ("context_kwargs", "safe_attributes", "expected_attrs"),
        [
            pytest.param(
                {
                    "notebook_id": "1159599290225695",
                    "notebook_path": _release_gate_notebook_path("01_manual_export"),
                    "current_run_id": "14651833077294",
                },
                {
                    "clusterId": "0331-140126-1ivzb25h-v2n",
                    "jobId": "1083293807084914",
                    "multitaskParentRunId": "385743215446167",
                    "rootRunId": "14651833077294",
                    "runId": "14651833077294",
                    "taskKey": "manual_export",
                    "jobClusterType": "serverless",
                },
                {
                    "databricks.job.id": "1083293807084914",
                    "databricks.job.run.id": "385743215446167",
                    "databricks.job.run.task.id": "14651833077294",
                },
                id="multitask-prefers-parent-run",
            ),
            pytest.param(
                {
                    "notebook_id": "1159599290245753",
                    "notebook_path": _release_gate_notebook_path("06_forked_export"),
                    "current_run_id": "416802563617675",
                },
                {
                    "clusterId": "0331-140126-1ivzb25h-v2n",
                    "jobId": "916556134674338",
                    "runId": "416802563617675",
                    "taskKey": "forked_export",
                    "jobClusterType": "serverless",
                },
                {
                    "databricks.job.id": "916556134674338",
                    "databricks.job.run.id": "416802563617675",
                    "databricks.job.run.task.id": "416802563617675",
                },
                id="single-task-uses-current-run",
            ),
        ],
    )
    def test_context_resolves_job_run_ids(self, monkeypatch, context_kwargs, safe_attributes, expected_attrs):
        attrs = self._detect_with_dbutils_context(
            monkeypatch,
            _DbutilsContext(
                user_name="user@example.com",
                safe_payload={"attributes": safe_attributes},
                payload={"tags": {"orgId": "1444828305810485"}},
                **context_kwargs,
            ),
        )

        _assert_attr_subset(attrs, expected_attrs)


class TestProcessResponseProgress:
    def test_execution_progress_sets_inflight_tasks(self, otel_env):
        traced, _interceptor = _traced_response_iterator(
            [_make_progress_response(7), _make_response(resp_type="result_complete")],
            "test.progress",
        )
        list(traced)

        spans = otel_env.get_finished_spans()
        assert spans[0].attributes["spark.connect.inflight_tasks"] == 7

    def test_result_complete_sets_completed(self, otel_env):
        traced, _interceptor = _traced_response_iterator(
            [_make_response(resp_type="result_complete")],
            "test.complete",
        )
        list(traced)

        spans = otel_env.get_finished_spans()
        assert spans[0].attributes["spark.connect.completed"] is True


class TestRecordMetrics:
    def test_metrics_from_response_adds_plan_metric_events(self, otel_env):
        traced, _interceptor = _traced_response_iterator(
            [
                _make_metric_response(
                    op_id="op-m",
                    node_name="Scan parquet",
                    metric_name="number of output rows",
                    metric_value=500,
                )
            ],
            "test.metrics",
        )
        list(traced)

        finished = otel_env.get_finished_spans()
        assert finished[0].attributes["spark.connect.plan.metric_events"] == 1
        metric_events = [ev for ev in finished[0].events if ev.name == "spark.connect.plan.metric"]
        assert len(metric_events) == 1
        assert metric_events[0].attributes["spark.plan.node"] == "Scan parquet"
        assert metric_events[0].attributes["spark.plan.metric.name"] == "number of output rows"
        assert metric_events[0].attributes["spark.plan.metric.value"] == 500

    def test_plan_metric_event_fields_truncated(self, otel_env):
        traced, _interceptor = _traced_response_iterator(
            [_make_metric_response(op_id="op-t", node_name="A" * 100, metric_name="B" * 50, metric_value=1)],
            "test.trunc",
        )
        list(traced)

        finished = otel_env.get_finished_spans()
        metric_event = next(ev for ev in finished[0].events if ev.name == "spark.connect.plan.metric")
        assert len(metric_event.attributes["spark.plan.node"]) <= 128
        assert len(metric_event.attributes["spark.plan.metric.name"]) <= 128


class TestOAuthTokenAcquisition:
    @patch("urllib.request.urlopen")
    @patch("time.sleep")
    def test_successful_token_acquisition(self, mock_sleep, mock_urlopen):
        import json
        resp_body = json.dumps({"access_token": "tok-123"}).encode()
        mock_resp = MagicMock()
        mock_resp.read.return_value = resp_body
        mock_resp.__enter__ = MagicMock(return_value=mock_resp)
        mock_resp.__exit__ = MagicMock(return_value=False)
        mock_urlopen.return_value = mock_resp

        spark = MagicMock()
        spark.conf.get.side_effect = Exception("not set")

        token = _acquire_oauth_token(
            "https://host.com",
            "cid",
            "csec",
            spark_session=spark,
            conf_getter=conf_get,
        )
        assert token == "tok-123"
        mock_sleep.assert_not_called()

    @patch("urllib.request.urlopen")
    @patch("time.sleep")
    def test_retries_and_returns_none(self, mock_sleep, mock_urlopen):
        mock_urlopen.side_effect = Exception("network error")

        spark = MagicMock()
        spark.conf.get.side_effect = Exception("not set")

        token = _acquire_oauth_token(
            "https://host.com",
            "cid",
            "csec",
            spark_session=spark,
            conf_getter=conf_get,
        )
        assert token is None
        # Should have retried: sleep(1) then sleep(2)
        assert mock_sleep.call_count == 2
        assert mock_sleep.call_args_list[0][0][0] == 1  # 2^0
        assert mock_sleep.call_args_list[1][0][0] == 2  # 2^1


class TestInterceptUnaryUnary:
    @pytest.mark.parametrize(
        ("method", "result_value", "expected_span"),
        [("/Service/AnalyzePlan", "result", "spark.connect.AnalyzePlan"), ("/Service/Config", "raw", None)],
    )
    def test_intercept_unary_unary(self, otel_env, method, result_value, expected_span):
        tracer = trace.get_tracer("test")
        interceptor = ConnectInterceptor(tracer)
        cont = MagicMock(return_value=result_value)

        result = interceptor.intercept_unary_unary(cont, _call_details(method), _make_request())
        assert result == result_value

        spans = otel_env.get_finished_spans()
        if expected_span is None:
            assert len(spans) == 0
        else:
            assert len(spans) == 1
            assert spans[0].name == expected_span
