"""OTLP exporter and transport helpers shared across runtimes."""

from __future__ import annotations

import importlib
import urllib.parse
from collections.abc import Callable
from typing import Any, Literal

SignalName = Literal["logs", "metrics", "traces"]

_OTLP_EXPORTER_SPECS: dict[tuple[str, SignalName], tuple[str, str]] = {
    ("grpc", "traces"): (
        "opentelemetry.exporter.otlp.proto.grpc.trace_exporter",
        "OTLPSpanExporter",
    ),
    ("grpc", "metrics"): (
        "opentelemetry.exporter.otlp.proto.grpc.metric_exporter",
        "OTLPMetricExporter",
    ),
    ("grpc", "logs"): (
        "opentelemetry.exporter.otlp.proto.grpc._log_exporter",
        "OTLPLogExporter",
    ),
    ("http/protobuf", "traces"): (
        "opentelemetry.exporter.otlp.proto.http.trace_exporter",
        "OTLPSpanExporter",
    ),
    ("http/protobuf", "metrics"): (
        "opentelemetry.exporter.otlp.proto.http.metric_exporter",
        "OTLPMetricExporter",
    ),
    ("http/protobuf", "logs"): (
        "opentelemetry.exporter.otlp.proto.http._log_exporter",
        "OTLPLogExporter",
    ),
}


def build_otlp_exporter(
    signal: SignalName,
    endpoint: str,
    protocol: str,
    headers: dict[str, str],
    *,
    timeout: float | None = None,
    transport=None,
    endpoint_is_signal_specific: bool = False,
    module_importer: Callable[[str], Any] = importlib.import_module,
):
    """Build an OTLP exporter for the requested signal and protocol."""
    from pyspark_otel.config import ensure_transport_config, otlp_signal_endpoint

    normalized_protocol = str(protocol or "").strip().lower()
    if not normalized_protocol:
        normalized_protocol = "http/protobuf"
    if normalized_protocol not in {"grpc", "http/protobuf"}:
        raise ValueError(
            f"Unsupported OTLP protocol {protocol!r}; pyspark-otel supports 'http/protobuf' and 'grpc'"
        )
    transport = ensure_transport_config(transport)

    exporter_class = otlp_exporter_class(
        normalized_protocol,
        signal,
        module_importer=module_importer,
    )

    exporter_kwargs = {"headers": dict(headers or {})}
    if timeout is not None:
        exporter_kwargs["timeout"] = timeout

    if normalized_protocol == "grpc":
        grpc_endpoint, insecure = grpc_endpoint_config(endpoint)
        exporter_kwargs["endpoint"] = grpc_endpoint
        if insecure is not None:
            exporter_kwargs["insecure"] = insecure
        compression = grpc_compression_value(transport.compression)
        if compression is not None:
            exporter_kwargs["compression"] = compression
        credentials = grpc_credentials_for_transport(transport, insecure=insecure)
        if credentials is not None:
            exporter_kwargs["credentials"] = credentials
        return exporter_class(**exporter_kwargs), grpc_endpoint

    signal_endpoint = (
        str(endpoint or "").rstrip("/")
        if endpoint_is_signal_specific
        else otlp_signal_endpoint(endpoint, signal)
    )
    exporter_kwargs["endpoint"] = signal_endpoint
    compression = http_compression_value(transport.compression)
    if compression is not None:
        exporter_kwargs["compression"] = compression
    if transport.certificate_file:
        exporter_kwargs["certificate_file"] = transport.certificate_file
    if transport.client_key_file:
        exporter_kwargs["client_key_file"] = transport.client_key_file
    if transport.client_certificate_file:
        exporter_kwargs["client_certificate_file"] = transport.client_certificate_file
    return exporter_class(**exporter_kwargs), signal_endpoint


def otlp_exporter_class(
    protocol: str,
    signal: SignalName,
    *,
    module_importer: Callable[[str], Any] = importlib.import_module,
):
    """Return the SDK exporter class for a normalized OTLP protocol and signal."""
    module_name, class_name = _OTLP_EXPORTER_SPECS[(protocol, signal)]
    return getattr(module_importer(module_name), class_name)


def _transport_file_bytes(path: str) -> bytes | None:
    clean = str(path or "").strip()
    if not clean:
        return None
    with open(clean, "rb") as handle:
        return handle.read()


def http_compression_value(name: str):
    """Map a normalized HTTP compression name to the SDK enum."""
    clean = str(name or "").strip().lower()
    if not clean:
        return None
    from opentelemetry.exporter.otlp.proto.http import Compression

    mapping = {
        "none": Compression.NoCompression,
        "gzip": Compression.Gzip,
        "deflate": Compression.Deflate,
    }
    return mapping[clean]


def grpc_compression_value(name: str):
    """Map a normalized gRPC compression name to the grpc enum."""
    clean = str(name or "").strip().lower()
    if not clean:
        return None
    import grpc

    mapping = {
        "none": grpc.Compression.NoCompression,
        "gzip": grpc.Compression.Gzip,
        "deflate": grpc.Compression.Deflate,
    }
    return mapping[clean]


def grpc_credentials_for_transport(transport, *, insecure: bool | None = None):
    """Build grpc channel credentials from transport files when needed."""
    from pyspark_otel.config import ensure_transport_config

    transport = ensure_transport_config(transport)
    if insecure is True and (
        transport.certificate_file
        or transport.client_key_file
        or transport.client_certificate_file
    ):
        raise ValueError(
            "gRPC TLS transport settings require a secure endpoint, not grpc:// or http://"
        )
    if transport.client_certificate_file and not transport.client_key_file:
        raise ValueError("gRPC client certificates require client_key_file")
    if not (
        transport.certificate_file
        or transport.client_key_file
        or transport.client_certificate_file
    ):
        return None

    import grpc

    return grpc.ssl_channel_credentials(
        root_certificates=_transport_file_bytes(transport.certificate_file),
        private_key=_transport_file_bytes(transport.client_key_file),
        certificate_chain=_transport_file_bytes(transport.client_certificate_file),
    )


def grpc_channel_for_endpoint(endpoint: str, transport):
    """Open a gRPC channel using the same transport rules as exporter setup."""
    from pyspark_otel.config import ensure_transport_config

    transport = ensure_transport_config(transport)
    import grpc

    grpc_endpoint, insecure = grpc_endpoint_config(endpoint)
    compression = grpc_compression_value(transport.compression)
    if insecure is True:
        credentials = grpc_credentials_for_transport(transport, insecure=insecure)
        if credentials is not None:
            raise ValueError(
                "gRPC TLS transport settings require a secure endpoint, not grpc:// or http://"
            )
        channel = grpc.insecure_channel(grpc_endpoint, compression=compression)
        return channel, grpc_endpoint

    credentials = grpc_credentials_for_transport(transport, insecure=insecure)
    if credentials is None:
        credentials = grpc.ssl_channel_credentials()
    channel = grpc.secure_channel(grpc_endpoint, credentials, compression=compression)
    return channel, grpc_endpoint


def http_transport_request_kwargs(transport) -> dict[str, Any]:
    """Map transport settings to requests-style TLS kwargs."""
    from pyspark_otel.config import ensure_transport_config

    transport = ensure_transport_config(transport)
    kwargs: dict[str, Any] = {}
    if transport.certificate_file:
        kwargs["verify"] = transport.certificate_file
    if transport.client_certificate_file and transport.client_key_file:
        kwargs["cert"] = (
            transport.client_certificate_file,
            transport.client_key_file,
        )
    elif transport.client_certificate_file:
        kwargs["cert"] = transport.client_certificate_file
    return kwargs


def grpc_endpoint_config(endpoint: str) -> tuple[str, bool | None]:
    """Normalize a gRPC OTLP endpoint and infer whether it should be insecure."""
    parsed = urllib.parse.urlparse(endpoint or "")
    if parsed.scheme in {"grpc", "http"}:
        return parsed.netloc or parsed.path, True
    if parsed.scheme == "https":
        return parsed.netloc or parsed.path, False
    if parsed.scheme:
        return endpoint, None
    return endpoint, None
