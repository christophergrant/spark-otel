"""Configuration validation and endpoint probe helpers."""

from __future__ import annotations

from pyspark_otel._config_utils import databricks_sdk_host, workspace_to_otlp_endpoint
from pyspark_otel._optional_deps import optional_dependency_message
from pyspark_otel.config import OtelAuthConfig, OtelConfig, OtlpTransportConfig, ValidationResult
from pyspark_otel.runtime_config import resolve_config


def _minimal_otlp_trace_probe_request():
    from opentelemetry.proto.collector.trace.v1 import trace_service_pb2
    from opentelemetry.proto.common.v1 import common_pb2
    from opentelemetry.proto.resource.v1 import resource_pb2
    from opentelemetry.proto.trace.v1 import trace_pb2

    return trace_service_pb2.ExportTraceServiceRequest(
        resource_spans=[
            trace_pb2.ResourceSpans(
                resource=resource_pb2.Resource(
                    attributes=[
                        common_pb2.KeyValue(
                            key="service.name",
                            value=common_pb2.AnyValue(string_value="pyspark-otel-validate"),
                        )
                    ]
                ),
                scope_spans=[
                    trace_pb2.ScopeSpans(
                        spans=[
                            trace_pb2.Span(
                                trace_id=b"\x01" * 16,
                                span_id=b"\x02" * 8,
                                name="validate_config",
                                start_time_unix_nano=1,
                                end_time_unix_nano=2,
                            )
                        ]
                    )
                ],
            )
        ]
    )


def _minimal_otlp_trace_probe_payload() -> bytes:
    return _minimal_otlp_trace_probe_request().SerializeToString()


def _resolve_validation_endpoint(spark_session, resolved: OtelConfig) -> str:
    ep = resolved.endpoint
    if ep:
        return ep
    if spark_session is not None:
        try:
            ws = spark_session.conf.get("spark.databricks.workspaceUrl")
            if ws:
                return workspace_to_otlp_endpoint(ws)
        except Exception:
            pass
    if resolved.profile:
        sdk_host = databricks_sdk_host(resolved.profile)
        if sdk_host:
            return workspace_to_otlp_endpoint(sdk_host)
    return ""


def _has_authorization_header(headers: dict[str, str]) -> bool:
    return any(k.lower() == "authorization" for k in headers)


def _resolve_validation_headers(spark_session, resolved: OtelConfig, ep: str, errors: list[str]):
    headers: dict[str, str] = {}
    auth_mode = (resolved.auth.mode or "").strip().lower()
    try:
        base_headers = {
            **dict(resolved.headers),
            **dict(resolved.auth.headers),
        }
        if auth_mode in {"none", "custom"}:
            return True, dict(base_headers), auth_mode

        from pyspark_otel._export_common import resolve_auth_headers

        headers = {
            **dict(resolved.headers),
            **resolve_auth_headers(spark_session, resolved, ep),
        }
        if headers and _has_authorization_header(headers):
            return True, headers, auth_mode
        errors.append("Auth resolved but no Authorization header produced. Check spark.otel.auth.client.id/secret.")
    except ImportError:
        errors.append(
            optional_dependency_message(
                "Auth validation",
                extra="databricks",
                packages=("databricks-sdk", "OpenTelemetry SDK"),
            )
        )
    except Exception as e:
        errors.append(f"Auth failed: {e}")
    return False, headers, auth_mode


def _probe_otlp_grpc(trace_plan, headers: dict[str, str], ep: str, errors: list[str]) -> bool:
    try:
        import grpc
        from opentelemetry.proto.collector.trace.v1 import trace_service_pb2_grpc

        from pyspark_otel._export_common import grpc_channel_for_endpoint

        metadata = list(dict(headers).items())
        channel, _grpc_target = grpc_channel_for_endpoint(trace_plan.endpoint, trace_plan.transport)
        try:
            grpc.channel_ready_future(channel).result(timeout=5)
            stub = trace_service_pb2_grpc.TraceServiceStub(channel)
            stub.Export(
                _minimal_otlp_trace_probe_request(),
                metadata=metadata,
                timeout=trace_plan.timeout,
            )
            return True
        finally:
            channel.close()
    except ImportError:
        errors.append(
            optional_dependency_message(
                "gRPC endpoint validation",
                extra="grpc",
                packages=("grpcio", "OTLP gRPC exporter"),
            )
        )
    except grpc.FutureTimeoutError:
        errors.append(f"Cannot reach gRPC endpoint {ep}: channel did not become ready")
    except grpc.RpcError as e:
        code_fn = getattr(e, "code", None)
        code = code_fn() if callable(code_fn) else None
        if code in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED):
            errors.append(f"Authentication rejected (gRPC {code.name}). Check credentials or headers.")
        elif code == grpc.StatusCode.INVALID_ARGUMENT:
            return True  # Collector is reachable and understood the OTLP RPC.
        else:
            code_name = getattr(code, "name", "unknown")
            errors.append(f"Endpoint error: gRPC {code_name}")
    except Exception as e:
        errors.append(f"Cannot reach gRPC endpoint {ep}: {e}")
    return False


def _probe_otlp_http(trace_plan, headers: dict[str, str], ep: str, errors: list[str]) -> bool:
    import urllib.error
    import urllib.request

    try:
        payload = _minimal_otlp_trace_probe_payload()
        if (
            trace_plan.transport.certificate_file
            or trace_plan.transport.client_key_file
            or trace_plan.transport.client_certificate_file
        ):
            import requests

            from pyspark_otel._export_common import http_transport_request_kwargs

            response = requests.post(
                f"{trace_plan.endpoint.rstrip('/')}/v1/traces",
                data=payload,
                headers={**headers, "Content-Type": "application/x-protobuf"},
                timeout=trace_plan.timeout,
                **http_transport_request_kwargs(trace_plan.transport),
            )
            code = response.status_code
            if 200 <= code < 300:
                return True
            if code in (401, 403):
                errors.append(f"Authentication rejected (HTTP {code}). Check OAuth client ID and secret.")
            else:
                errors.append(f"Endpoint returned HTTP {code}")
            return False

        req = urllib.request.Request(
            f"{trace_plan.endpoint.rstrip('/')}/v1/traces",
            data=payload,
            headers={**headers, "Content-Type": "application/x-protobuf"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=trace_plan.timeout) as resp:
            code = resp.getcode()
            if 200 <= code < 300:
                return True
            errors.append(f"Endpoint returned HTTP {code}")
    except ImportError:
        errors.append(
            optional_dependency_message(
                "HTTP endpoint validation",
                packages=("OTLP protobuf support",),
            )
        )
    except urllib.error.HTTPError as e:
        if e.code in (401, 403):
            errors.append(f"Authentication rejected (HTTP {e.code}). Check OAuth client ID and secret.")
        else:
            errors.append(f"Endpoint error: HTTP {e.code}")
    except Exception as e:
        errors.append(f"Cannot reach endpoint {ep}: {e}")
    return False


def validate_config(
    spark_session=None,
    *,
    destination: str | None = None,
    traces_table: str | None = None,
    logs_table: str | None = None,
    metrics_table: str | None = None,
    endpoint: str | None = None,
    service_name: str | None = None,
    auth: OtelAuthConfig | None = None,
    transport: OtlpTransportConfig | None = None,
    config: OtelConfig | None = None,
) -> ValidationResult:
    """Validate that config, auth, and endpoint are working.

    Resolves config the same way the entry points do, then:
    1. Checks that an endpoint is configured
    2. Acquires auth headers (OAuth token, bearer, native)
    3. Sends a test HTTP request to the OTLP endpoint
    4. Returns a :class:`ValidationResult` with pass/fail and error details

    Use this to verify your setup before running a workload::

        from pyspark_otel.validation import validate_config

        result = validate_config(spark, destination="my_catalog.otel")
        print(result)  # OK — endpoint=https://... tables={...}
    """
    errors: list[str] = []

    # Resolve config
    resolved = resolve_config(
        spark_session,
        destination=destination,
        traces_table=traces_table,
        logs_table=logs_table,
        metrics_table=metrics_table,
        endpoint=endpoint,
        service_name=service_name,
        auth=auth,
        transport=transport,
        config=config,
        create_tables=False,
    )

    # 1. Check endpoint
    ep = _resolve_validation_endpoint(spark_session, resolved)
    protocol = (resolved.protocol or "").strip().lower() or "http/protobuf"
    transport_settings = resolved.transport
    if not ep:
        errors.append(
            "No OTLP endpoint configured. Set endpoint=, spark.otel.exporter.otlp.endpoint,"
            " or run on Databricks for auto-detection."
        )

    # 2. Check tables
    tables = resolved.tables.as_dict()
    non_empty_tables = {k: v for k, v in tables.items() if v}
    if not non_empty_tables and ep and ep.rstrip("/").endswith("/api/2.0/otel"):
        errors.append("No UC tables configured. Set destination= or provide table names.")

    # 3. Acquire auth headers
    auth_ok = False
    auth_mode = (resolved.auth.mode or "").strip().lower()
    headers: dict[str, str] = {}
    if ep:
        auth_ok, headers, auth_mode = _resolve_validation_headers(spark_session, resolved, ep, errors)

    # 4. Test endpoint connectivity
    endpoint_ok = False
    if ep and auth_ok:
        from pyspark_otel._export_plan import primary_signal_export_plan

        trace_plan = primary_signal_export_plan(
            "traces",
            endpoint=ep,
            protocol=protocol,
            headers=headers,
            table=resolved.tables.traces,
            transport=transport_settings,
            timeout=10,
        )
        headers = trace_plan.headers
        if auth_mode not in {"none", "custom"} and not _has_authorization_header(headers):
            auth_ok = False
            errors.append(
                "Auth resolved but export plan produced no Authorization header. Check auth headers and routing."
            )
        elif protocol == "grpc":
            endpoint_ok = _probe_otlp_grpc(trace_plan, headers, ep, errors)
        else:
            endpoint_ok = _probe_otlp_http(trace_plan, headers, ep, errors)

    return ValidationResult(
        ok=len(errors) == 0,
        endpoint=ep,
        auth_ok=auth_ok,
        endpoint_ok=endpoint_ok,
        tables=non_empty_tables,
        errors=errors,
    )
