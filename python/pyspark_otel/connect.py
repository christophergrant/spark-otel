"""Spark Connect gRPC interception for Databricks Serverless instrumentation."""

import logging
import threading
import weakref
from dataclasses import dataclass
from typing import Any, Optional

from pyspark_otel._optional_deps import optional_dependency_message
from pyspark_otel._otel_context import is_instrumentation_suppressed
from pyspark_otel._otel_scope import get_tracer as _schema_get_tracer
from pyspark_otel._otel_scope import get_tracer_from_provider
from pyspark_otel._version import __version__ as __version__
from pyspark_otel.error_taxonomy import set_span_error_attributes
from pyspark_otel.hooks import (
    InstrumentationHooks,
    SpanHookContext,
    apply_attribute_filter,
    get_instrumentation_hooks,
    run_span_hook,
    should_start_span,
)

grpc: Any | None
try:
    import grpc as _grpc

    grpc = _grpc
except ImportError:  # pragma: no cover - exercised in minimal classic environments
    grpc = None

try:
    from pyspark_otel.telemetry_policy import is_sensitive_telemetry_key
except Exception:
    _SENSITIVE_METADATA_KEY_PARTS = (
        "authorization",
        "bearer",
        "credential",
        "password",
        "secret",
        "token",
        "x-api-key",
    )

    def is_sensitive_telemetry_key(key) -> bool:
        lowered = str(key).lower()
        return any(part in lowered for part in _SENSITIVE_METADATA_KEY_PARTS)

logger = logging.getLogger("pyspark.otel.connect")

try:
    from opentelemetry import trace
    from opentelemetry.trace import SpanKind, StatusCode
    _HAS_OTEL = True
except ImportError:
    _HAS_OTEL = False

_lock = threading.Lock()
_session_states: weakref.WeakKeyDictionary[Any, "_ConnectSessionState"] = weakref.WeakKeyDictionary()


@dataclass(slots=True)
class _ConnectSessionState:
    original_stub: Any
    original_channel: Any
    intercepted_channel: Any
    interceptor: Any
    tracer: Any


def instrument_connect(spark_session) -> Optional["ConnectInterceptor"]:
    """Install a gRPC interceptor on a Spark Connect session."""
    with _lock:
        if grpc is None:
            logger.warning(
                optional_dependency_message(
                    "Spark Connect interceptor",
                    extra="connect",
                    packages=("grpcio", "databricks-connect"),
                )
            )
            return None

        try:
            client = spark_session.client
        except AttributeError as e:
            logger.debug("Session missing expected gRPC attributes: %s", e)
            return None

        if client in _session_states:
            logger.warning("Connect interceptor already installed for this session")
            return None

        try:
            original_channel = client._channel
            original_stub = client._internal_stub
        except AttributeError as e:
            logger.debug("Session missing expected gRPC attributes: %s", e)
            return None

        # Prefer the local provider set up by standalone exports. If global
        # OpenTelemetry is already owned by the user, pyspark_otel must still
        # export its own Connect spans through its own provider.
        tracer = _get_tracer()

        try:
            interceptor = _install_interceptor(
                client,
                tracer,
                original_stub=original_stub,
                original_channel=original_channel,
            )
        except AttributeError as e:
            logger.debug("gRPC interceptor setup failed (missing attribute): %s", e)
            _restore_client(client, original_stub, original_channel)
            return None
        except Exception as e:
            logger.warning("gRPC interceptor setup failed: %s: %s", type(e).__name__, e)
            _restore_client(client, original_stub, original_channel)
            return None

        logger.info("Spark Connect gRPC interceptor installed")
        return interceptor


def uninstrument_connect(spark_session) -> None:
    """Remove the interceptor, restoring the original channel and stub."""
    with _lock:
        client = _get_connect_client(spark_session)
        if client is None:
            return

        state = _session_states.get(client)
        if state is None:
            return

        if _restore_client(client, state.original_stub, state.original_channel):
            _session_states.pop(client, None)
            logger.info("Spark Connect gRPC interceptor removed")


def get_local_tracer_provider():
    """Return the pyspark_otel trace provider, if standalone export configured one."""
    try:
        from pyspark_otel.trace_export import _current_tracer_provider

        return _current_tracer_provider()
    except Exception:
        return None


def _get_tracer():
    provider = get_local_tracer_provider()
    if provider is not None:
        try:
            return get_tracer_from_provider(provider, "pyspark.otel.connect")
        except Exception:
            pass

    if _HAS_OTEL:
        tracer = _schema_get_tracer("pyspark.otel.connect")
        provider = trace.get_tracer_provider()
        proxy_type = getattr(trace, "ProxyTracerProvider", None)
        if proxy_type is None or not isinstance(provider, proxy_type):
            return tracer
    return _schema_get_tracer("pyspark.otel.connect") if _HAS_OTEL else None


def reinstall_interceptor(spark_session) -> None:
    """Re-install the gRPC interceptor on the passed Connect session."""
    with _lock:
        if grpc is None:
            logger.warning(
                optional_dependency_message(
                    "Spark Connect interceptor",
                    extra="connect",
                    packages=("grpcio", "databricks-connect"),
                )
            )
            return

        try:
            client = spark_session.client
        except AttributeError:
            raise

        state = _session_states.get(client)
        if state is not None:
            if not _restore_client(client, state.original_stub, state.original_channel):
                raise RuntimeError("Could not restore existing Spark Connect interceptor")
            _session_states.pop(client, None)
            original_channel = state.original_channel
            original_stub = state.original_stub
        else:
            try:
                original_channel = client._channel
                original_stub = client._internal_stub
            except AttributeError:
                raise

        tracer = _get_tracer()

        try:
            _install_interceptor(
                client,
                tracer,
                original_stub=original_stub,
                original_channel=original_channel,
            )
        except Exception:
            _restore_client(client, original_stub, original_channel)
            raise

        logger.info("Spark Connect gRPC interceptor reinstalled on session")


def _reset() -> None:
    """Restore every tracked client and clear internal state."""
    with _lock:
        for client, state in list(_session_states.items()):
            if _restore_client(client, state.original_stub, state.original_channel):
                _session_states.pop(client, None)


def _install_interceptor(client, tracer, *, original_stub, original_channel):
    interceptor = ConnectInterceptor(tracer)
    grpc_mod = grpc
    if grpc_mod is None:
        raise RuntimeError(
            optional_dependency_message(
                "Spark Connect interceptor",
                extra="connect",
                packages=("grpcio", "databricks-connect"),
            )
        )
    intercepted_channel = grpc_mod.intercept_channel(original_channel, interceptor)

    from pyspark.sql.connect.proto import base_pb2_grpc

    client._stub = base_pb2_grpc.SparkConnectServiceStub(intercepted_channel)
    client._channel = intercepted_channel
    state = _ConnectSessionState(
        original_stub=original_stub,
        original_channel=original_channel,
        intercepted_channel=intercepted_channel,
        interceptor=interceptor,
        tracer=tracer,
    )
    try:
        _session_states[client] = state
    except TypeError as exc:
        _restore_client(client, original_stub, original_channel)
        raise TypeError("Spark Connect client cannot be weakly tracked") from exc
    return interceptor


def _get_connect_client(spark_session):
    """Get the Connect client from a SparkSession, or None."""
    if spark_session is None:
        return None
    try:
        return spark_session.client
    except Exception:
        return None


def _restore_client(client, original_stub, original_channel):
    """Best-effort restore of the gRPC client on failure."""
    try:
        if original_stub is not None:
            client._stub = original_stub
        if original_channel is not None:
            client._channel = original_channel
        return True
    except Exception:
        logger.debug("Could not restore Spark Connect client", exc_info=True)
        return False


if grpc is not None:
    class ConnectInterceptor(
        grpc.UnaryUnaryClientInterceptor,
        grpc.UnaryStreamClientInterceptor,
        grpc.StreamUnaryClientInterceptor,
    ):
        """gRPC interceptor that creates OTel spans for Spark Connect operations."""

        def __init__(
            self,
            tracer=None,
            *,
            server_address: str = "",
            hooks: InstrumentationHooks | None = None,
        ):
            self.discovered_headers: dict[str, str] = {}
            self._tracer = tracer
            self._hooks = hooks or get_instrumentation_hooks()

        # -- Unary-Stream: ExecutePlan, ReattachExecute --

        def intercept_unary_stream(self, continuation, client_call_details, request):
            if is_instrumentation_suppressed():
                return continuation(client_call_details, request)

            method = _short_method(client_call_details.method)

            if "ExecutePlan" not in method and "ReattachExecute" not in method:
                return continuation(client_call_details, request)

            span = None
            span_name = f"spark.connect.{method}"
            hook_context = SpanHookContext(
                signal="traces",
                instrumentation="pyspark_otel.connect",
                operation=span_name,
                request=request,
                method=client_call_details.method,
            )
            attrs = apply_attribute_filter(
                _request_attrs(
                    request,
                    method,
                    client_call_details.method,
                ),
                hook_context,
                self._hooks,
            )
            if (
                self._tracer is not None
                and should_start_span(span_name, attrs, hook_context, self._hooks)
            ):
                span = self._tracer.start_span(
                    span_name,
                    kind=SpanKind.CLIENT,
                    attributes=attrs,
                )
                run_span_hook(span, attrs, hook_context, self._hooks)

            response_iterator = continuation(client_call_details, request)
            return _TracedResponseIterator(response_iterator, span, method, self)

        # -- Unary-Unary: AnalyzePlan, Config, Interrupt --

        def intercept_unary_unary(self, continuation, client_call_details, request):
            if is_instrumentation_suppressed():
                return continuation(client_call_details, request)

            if self._tracer is None:
                return continuation(client_call_details, request)

            method = _short_method(client_call_details.method)
            if "AnalyzePlan" in method:
                span_name = "spark.connect.AnalyzePlan"
                hook_context = SpanHookContext(
                    signal="traces",
                    instrumentation="pyspark_otel.connect",
                    operation=span_name,
                    request=request,
                    method=client_call_details.method,
                )
                attrs = apply_attribute_filter(
                    _request_attrs(
                        request,
                        method,
                        client_call_details.method,
                    ),
                    hook_context,
                    self._hooks,
                )
                if not should_start_span(span_name, attrs, hook_context, self._hooks):
                    return continuation(client_call_details, request)
                span = self._tracer.start_span(
                    span_name,
                    kind=SpanKind.CLIENT,
                    attributes=attrs,
                )
                run_span_hook(span, attrs, hook_context, self._hooks)
                try:
                    result = continuation(client_call_details, request)
                except Exception as exc:
                    set_span_error_attributes(span, exc)
                    span.set_status(StatusCode.ERROR, str(exc))
                    span.record_exception(exc)
                    raise
                else:
                    span.set_status(StatusCode.OK)
                    return result
                finally:
                    span.end()

            return continuation(client_call_details, request)

        # -- Stream-Unary: AddArtifacts --

        def intercept_stream_unary(self, continuation, client_call_details, request_iterator):
            return continuation(client_call_details, request_iterator)


    class _TracedResponseIterator:
        """Wraps a gRPC response stream, recording metrics into an OTel span."""

        def __init__(self, iterator, span, method: str, interceptor: ConnectInterceptor):
            self._iterator = iterator
            # Resolve the actual iterable — gRPC StreamWrapper may store it in _call.
            # Gracefully fall back to the original iterator if the attribute is absent.
            inner = getattr(iterator, "_call", None)
            self._inner_iter = inner if inner is not None else iterator
            self._span = span
            self._interceptor = interceptor
            self._response_count = 0
            self._total_rows = 0
            self._completed = False
            self._span_finished = False
            self._telemetry_parse_errors = 0

        def __iter__(self):
            return self

        def __next__(self):
            try:
                response = next(self._inner_iter)
            except StopIteration:
                self._finish_span(ok=True)
                raise
            except Exception as e:
                self._finish_span(ok=False, error=e)
                raise

            self._response_count += 1
            self._process_response_safe(response)
            return response

        def __getattr__(self, name):
            """Proxy all other attributes to the underlying gRPC response."""
            return getattr(self._iterator, name)

        def _process_response_safe(self, response):
            try:
                self._process_response(response)
            except Exception as exc:
                self._telemetry_parse_errors += 1
                logger.debug("Spark Connect telemetry response parsing failed: %s", exc)
                if self._span:
                    self._span.add_event(
                        "spark.connect.telemetry_parse_error",
                        attributes={
                            "exception.type": type(exc).__name__,
                            "exception.message": str(exc)[:256],
                        },
                    )

        def _process_response(self, response):
            op_id = getattr(response, "operation_id", "")
            if op_id and self._span:
                self._span.set_attribute("spark.connect.operation_id", op_id)

            server_session = getattr(response, "server_side_session_id", "")
            if server_session and self._span:
                self._span.set_attribute("spark.connect.server_session_id", server_session)

            resp_type = response.WhichOneof("response_type")
            if resp_type == "arrow_batch":
                self._total_rows += response.arrow_batch.row_count
            elif resp_type == "execution_progress" and self._span:
                progress = response.execution_progress
                self._span.set_attribute(
                    "spark.connect.inflight_tasks", progress.num_inflight_tasks
                )
            elif resp_type == "result_complete":
                self._completed = True

            if response.HasField("metrics"):
                self._record_metrics(response.metrics)

        def _record_metrics(self, metrics):
            if not self._span:
                return
            max_metric_events = 200
            recorded = 0
            for m in metrics.metrics:
                for key, val in m.execution_metrics.items():
                    if recorded >= max_metric_events:
                        break
                    metric_value = val.value
                    if not isinstance(metric_value, (str, bool, int, float)):
                        metric_value = str(metric_value)
                    self._span.add_event(
                        "spark.connect.plan.metric",
                        attributes={
                            "spark.plan.node": str(m.name)[:128],
                            "spark.plan.metric.name": str(key)[:128],
                            "spark.plan.metric.value": metric_value,
                        },
                    )
                    recorded += 1
                if recorded >= max_metric_events:
                    break
            if recorded > 0:
                self._span.set_attribute("spark.connect.plan.metric_events", recorded)

        def _finish_span(self, ok: bool, error: Exception | None = None):
            if self._span_finished:
                return
            self._span_finished = True
            try:
                # Capture trailing/initial metadata (Databricks headers)
                for getter_name in ("trailing_metadata", "initial_metadata"):
                    try:
                        md = getattr(self._iterator, getter_name)()
                        if md:
                            for key, value in md:
                                if isinstance(value, bytes):
                                    value = value.decode("utf-8", errors="replace")
                                if is_sensitive_telemetry_key(key):
                                    continue
                                if "databricks" in key.lower() or "request-id" in key.lower():
                                    self._interceptor.discovered_headers[key] = value
                    except Exception:
                        pass

                if self._span:
                    self._span.set_attribute("spark.connect.response_count", self._response_count)
                    self._span.set_attribute("spark.connect.total_rows", self._total_rows)
                    self._span.set_attribute("spark.connect.completed", self._completed)
                    self._span.set_attribute("spark.connect.telemetry_parse_errors", self._telemetry_parse_errors)

                    if ok:
                        self._span.set_status(StatusCode.OK)
                    else:
                        self._span.set_status(StatusCode.ERROR, str(error) if error else "")
                        if error:
                            set_span_error_attributes(self._span, error)
                            self._span.record_exception(error)

                    self._span.end()
            except Exception:
                # Never let span cleanup failures propagate to the caller — the
                # user's data iteration must not fail because of telemetry.
                pass

else:  # pragma: no cover - exercised in minimal classic environments
    class ConnectInterceptor:
        """Placeholder used when grpcio is not installed."""

        def __init__(self, tracer=None, *, server_address: str = "", hooks=None):
            self.discovered_headers: dict[str, str] = {}
            self._tracer = tracer
            self._hooks = hooks


def _short_method(method: str) -> str:
    """'/spark.connect.SparkConnectService/ExecutePlan' -> 'ExecutePlan'"""
    if method:
        return method.rsplit("/", 1)[-1]
    return method or "unknown"


def _request_attrs(request, method: str, full_method: str = "", *, server_address: str = "") -> dict[str, Any]:
    attrs: dict[str, Any] = {}
    if hasattr(request, "session_id") and request.session_id:
        attrs["spark.connect.session_id"] = request.session_id
    if hasattr(request, "operation_id") and request.operation_id:
        attrs["spark.connect.operation_id"] = request.operation_id
    if hasattr(request, "client_type") and request.client_type:
        attrs["spark.connect.client_type"] = request.client_type
    return attrs
