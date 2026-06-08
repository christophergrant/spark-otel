"""CloudWatch OTLP log export helpers for Databricks service credentials."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

_LOGS_SERVICE = "logs"
_DEFAULT_TIMEOUT_SECONDS = 10.0

_lock = threading.RLock()
_handler = None
_provider = None


def _clean_required(value: str | None, name: str) -> str:
    clean = str(value or "").strip()
    if not clean:
        raise ValueError(f"{name} is required")
    return clean


def _cloudwatch_logs_endpoint(region: str) -> str:
    clean_region = _clean_required(region, "region")
    return f"https://logs.{clean_region}.amazonaws.com/v1/logs"


def _cloudwatch_headers(log_group: str, log_stream: str) -> dict[str, str]:
    return {
        "x-aws-log-group": _clean_required(log_group, "log_group"),
        "x-aws-log-stream": _clean_required(log_stream, "log_stream"),
    }


def _resolve_dbutils(dbutils=None):
    if dbutils is not None:
        return dbutils
    try:
        import IPython

        ip = IPython.get_ipython()
        if ip is not None:
            return ip.user_ns.get("dbutils")
    except Exception:
        return None
    return None


def boto3_session_from_service_credential(
    service_credential: str,
    *,
    region: str,
    dbutils=None,
):
    """Create a boto3 session from a Databricks Unity Catalog service credential."""
    credential_name = _clean_required(service_credential, "service_credential")
    dbutils = _resolve_dbutils(dbutils)
    if dbutils is None:
        raise RuntimeError("dbutils is required to resolve a Databricks service credential")

    try:
        import boto3
    except ImportError as exc:
        raise RuntimeError("CloudWatch export requires boto3 in the Databricks environment") from exc

    provider = dbutils.credentials.getServiceCredentialsProvider(credential_name)
    return boto3.Session(botocore_session=provider, region_name=_clean_required(region, "region"))


def _credentials_getter_from_boto3_session(boto3_session) -> Callable[[], Any]:
    def _credentials():
        credentials = boto3_session.get_credentials()
        if credentials is None:
            raise RuntimeError("No AWS credentials resolved from the boto3 session")
        frozen = getattr(credentials, "get_frozen_credentials", None)
        return frozen() if callable(frozen) else credentials

    return _credentials


class _CloudWatchSigV4Auth:
    """requests-compatible auth object that signs each request with AWS SigV4."""

    def __init__(
        self,
        credentials_getter: Callable[[], Any],
        *,
        region: str,
        sigv4_auth_cls=None,
        aws_request_cls=None,
    ) -> None:
        self._credentials_getter = credentials_getter
        self._region = _clean_required(region, "region")
        self._sigv4_auth_cls = sigv4_auth_cls
        self._aws_request_cls = aws_request_cls

    def __call__(self, request):
        sigv4_auth_cls = self._sigv4_auth_cls
        aws_request_cls = self._aws_request_cls
        if sigv4_auth_cls is None or aws_request_cls is None:
            try:
                from botocore.auth import SigV4Auth
                from botocore.awsrequest import AWSRequest
            except ImportError as exc:
                raise RuntimeError("CloudWatch SigV4 signing requires botocore") from exc
            sigv4_auth_cls = sigv4_auth_cls or SigV4Auth
            aws_request_cls = aws_request_cls or AWSRequest

        aws_request = aws_request_cls(
            method=request.method,
            url=request.url,
            data=request.body,
            headers=dict(request.headers),
        )
        sigv4_auth_cls(self._credentials_getter(), _LOGS_SERVICE, self._region).add_auth(aws_request)
        request.headers.update(dict(aws_request.headers))
        return request


def _requests_session_for_boto3_session(boto3_session, *, region: str):
    try:
        import requests
    except ImportError as exc:
        raise RuntimeError("CloudWatch export requires requests") from exc

    session = requests.Session()
    session.auth = _CloudWatchSigV4Auth(
        _credentials_getter_from_boto3_session(boto3_session),
        region=region,
    )
    return session


def _otlp_log_exporter_class():
    try:
        from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
    except ImportError as exc:
        raise RuntimeError("CloudWatch export requires opentelemetry-exporter-otlp-proto-http") from exc
    return OTLPLogExporter


class _LoggerNameFilter(logging.Filter):
    def __init__(self, logger_name: str | None):
        super().__init__()
        self._logger_name = str(logger_name or "").strip()

    def filter(self, record: logging.LogRecord) -> bool:
        if not self._logger_name:
            return True
        return record.name == self._logger_name or record.name.startswith(f"{self._logger_name}.")


@dataclass(frozen=True)
class CloudWatchLogExportHandle:
    """Handle returned by ``configure_cloudwatch_log_export``."""

    service_credential: str
    region: str
    log_group: str
    log_stream: str
    endpoint: str
    logger_name: str | None
    _provider: Any
    _close_callback: Callable[[], None]

    def force_flush(self, *, timeout_millis: int = 10000) -> None:
        method = getattr(self._provider, "force_flush", None)
        if not callable(method):
            return
        try:
            method(timeout_millis=timeout_millis)
        except TypeError:
            method()

    def close(self) -> None:
        self._close_callback()

    def shutdown(self) -> None:
        self.close()

    def __enter__(self) -> CloudWatchLogExportHandle:
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.close()
        return False


def _validate_cloudwatch_log_stream(client, *, log_group: str, log_stream: str) -> None:
    response = client.describe_log_streams(
        logGroupName=log_group,
        logStreamNamePrefix=log_stream,
        limit=50,
    )
    for stream in response.get("logStreams", []) or []:
        if stream.get("logStreamName") == log_stream:
            return
    raise RuntimeError(f"CloudWatch log stream {log_group}/{log_stream} was not found")


def configure_cloudwatch_log_export(
    spark_session=None,
    *,
    service_credential: str,
    region: str,
    log_group: str,
    log_stream: str,
    service_name: str = "spark",
    logger_name: str | None = None,
    level: int = logging.INFO,
    validation: str = "off",
    timeout: float | None = None,
    dbutils=None,
    boto3_session=None,
) -> CloudWatchLogExportHandle:
    """Export Python ``logging`` records directly to CloudWatch Logs over OTLP.

    The exporter uses a Databricks Unity Catalog service credential to obtain AWS
    credentials and signs each OTLP HTTP request with SigV4.
    """
    clean_service_credential = _clean_required(service_credential, "service_credential")
    clean_region = _clean_required(region, "region")
    clean_log_group = _clean_required(log_group, "log_group")
    clean_log_stream = _clean_required(log_stream, "log_stream")
    validation_mode = str(validation or "off").strip().lower()
    if validation_mode not in {"off", "warn", "raise"}:
        raise ValueError("validation must be one of: off, warn, raise")

    if boto3_session is None:
        boto3_session = boto3_session_from_service_credential(
            clean_service_credential,
            region=clean_region,
            dbutils=dbutils,
        )

    if validation_mode in {"warn", "raise"}:
        try:
            _validate_cloudwatch_log_stream(
                boto3_session.client("logs", region_name=clean_region),
                log_group=clean_log_group,
                log_stream=clean_log_stream,
            )
        except Exception:
            if validation_mode == "raise":
                raise
            logging.getLogger("pyspark.otel.cloudwatch").warning(
                "CloudWatch log destination validation failed",
                exc_info=True,
            )

    endpoint = _cloudwatch_logs_endpoint(clean_region)
    headers = _cloudwatch_headers(clean_log_group, clean_log_stream)
    requested_logger_name = str(logger_name or "").strip() or None

    global _handler, _provider
    with _lock:
        _unconfigure_cloudwatch_log_export_locked()
        try:
            from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
            from opentelemetry.sdk._logs.export import SimpleLogRecordProcessor

            from pyspark_otel._export_common import shutdown_provider
            from pyspark_otel._resource_build import build_resource

            exporter = _otlp_log_exporter_class()(
                endpoint=endpoint,
                headers=headers,
                timeout=timeout or _DEFAULT_TIMEOUT_SECONDS,
                session=_requests_session_for_boto3_session(boto3_session, region=clean_region),
            )
            provider = LoggerProvider(resource=build_resource(spark_session, service_name))
            provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
            handler = LoggingHandler(level=level, logger_provider=provider)
            handler.addFilter(_LoggerNameFilter(requested_logger_name))
            target_logger = logging.getLogger(requested_logger_name)
            target_logger.addHandler(handler)
            if target_logger.level == logging.NOTSET or target_logger.level > level:
                target_logger.setLevel(level)
            _handler = handler
            _provider = provider
        except Exception:
            if "provider" in locals() and provider is not None:
                shutdown_provider(provider)
            raise

    return CloudWatchLogExportHandle(
        service_credential=clean_service_credential,
        region=clean_region,
        log_group=clean_log_group,
        log_stream=clean_log_stream,
        endpoint=endpoint,
        logger_name=requested_logger_name,
        _provider=provider,
        _close_callback=unconfigure_cloudwatch_log_export,
    )


def unconfigure_cloudwatch_log_export() -> None:
    with _lock:
        _unconfigure_cloudwatch_log_export_locked()


def _unconfigure_cloudwatch_log_export_locked() -> None:
    global _handler, _provider
    if _handler is not None:
        from pyspark_otel._export_common import remove_logging_handler

        remove_logging_handler(_handler)
        _handler = None
    if _provider is not None:
        from pyspark_otel._export_common import shutdown_provider

        shutdown_provider(_provider)
        _provider = None


def _error_code(exc: BaseException) -> str:
    response = getattr(exc, "response", None)
    if isinstance(response, Mapping):
        error = response.get("Error")
        if isinstance(error, Mapping):
            return str(error.get("Code") or "")
    return ""


def _ignore_code(exc: BaseException, *codes: str) -> bool:
    return _error_code(exc) in set(codes)


def ensure_cloudwatch_log_destination(client, *, log_group: str, log_stream: str) -> None:
    clean_log_group = _clean_required(log_group, "log_group")
    clean_log_stream = _clean_required(log_stream, "log_stream")
    try:
        client.create_log_group(logGroupName=clean_log_group)
    except Exception as exc:
        if not _ignore_code(exc, "ResourceAlreadyExistsException"):
            raise
    try:
        client.create_log_stream(logGroupName=clean_log_group, logStreamName=clean_log_stream)
    except Exception as exc:
        if not _ignore_code(exc, "ResourceAlreadyExistsException"):
            raise


def wait_for_cloudwatch_log_event(
    client,
    *,
    log_group: str,
    log_stream: str,
    marker: str,
    start_time_millis: int | None = None,
    timeout_seconds: float = 120.0,
    poll_seconds: float = 2.0,
) -> dict[str, Any]:
    clean_marker = _clean_required(marker, "marker")
    deadline = time.monotonic() + float(timeout_seconds)
    base_kwargs: dict[str, Any] = {
        "logGroupName": _clean_required(log_group, "log_group"),
        "logStreamNames": [_clean_required(log_stream, "log_stream")],
    }
    if start_time_millis is not None:
        base_kwargs["startTime"] = max(0, int(start_time_millis))

    while time.monotonic() < deadline:
        kwargs = dict(base_kwargs)
        while True:
            response = client.filter_log_events(**kwargs)
            for event in response.get("events", []) or []:
                message = str(event.get("message") or "")
                if clean_marker in message:
                    return dict(event)
            next_token = response.get("nextToken")
            if not next_token or next_token == kwargs.get("nextToken"):
                break
            kwargs["nextToken"] = next_token
        time.sleep(float(poll_seconds))

    raise AssertionError(
        f"CloudWatch log marker did not appear within {timeout_seconds:.0f}s: "
        f"log_group={base_kwargs['logGroupName']} log_stream={base_kwargs['logStreamNames'][0]}"
    )
