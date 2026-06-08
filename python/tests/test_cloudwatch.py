from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

from pyspark_otel import cloudwatch as cloudwatch_mod


def test_sigv4_auth_signs_prepared_request_headers():
    calls = {}

    class FakeAWSRequest:
        def __init__(self, *, method, url, data, headers):
            self.method = method
            self.url = url
            self.data = data
            self.headers = dict(headers)

    class FakeSigV4Auth:
        def __init__(self, credentials, service, region):
            calls["credentials"] = credentials
            calls["service"] = service
            calls["region"] = region

        def add_auth(self, request):
            request.headers["Authorization"] = "AWS4-HMAC-SHA256 signed"
            request.headers["X-Amz-Date"] = "20260511T000000Z"

    credentials = SimpleNamespace(access_key="akid")
    auth = cloudwatch_mod._CloudWatchSigV4Auth(
        lambda: credentials,
        region="us-west-2",
        sigv4_auth_cls=FakeSigV4Auth,
        aws_request_cls=FakeAWSRequest,
    )
    request = SimpleNamespace(
        method="POST",
        url="https://logs.us-west-2.amazonaws.com/v1/logs",
        body=b"otlp",
        headers={"Content-Type": "application/x-protobuf"},
    )

    signed = auth(request)

    assert signed.headers["Authorization"] == "AWS4-HMAC-SHA256 signed"
    assert signed.headers["X-Amz-Date"] == "20260511T000000Z"
    assert calls == {
        "credentials": credentials,
        "service": "logs",
        "region": "us-west-2",
    }


def test_boto3_session_from_service_credential_uses_databricks_provider(monkeypatch):
    captured = {}

    class FakeBoto3:
        class Session:
            def __init__(self, *, botocore_session, region_name):
                captured["botocore_session"] = botocore_session
                captured["region_name"] = region_name

    class FakeCredentials:
        def getServiceCredentialsProvider(self, name):
            captured["credential_name"] = name
            return "provider"

    monkeypatch.setitem(sys.modules, "boto3", FakeBoto3)
    dbutils = SimpleNamespace(credentials=FakeCredentials())

    cloudwatch_mod.boto3_session_from_service_credential(
        "sandbox-credential",
        region="us-west-2",
        dbutils=dbutils,
    )

    assert captured == {
        "credential_name": "sandbox-credential",
        "botocore_session": "provider",
        "region_name": "us-west-2",
    }


def test_configure_cloudwatch_log_export_builds_signed_otlp_exporter(monkeypatch):
    captured = {}

    class FakeExporter:
        def __init__(self, **kwargs):
            captured.update(kwargs)

        def export(self, batch):
            return object()

        def force_flush(self, *args, **kwargs):
            return True

        def shutdown(self, *args, **kwargs):
            captured["shutdown"] = True

    class FakeSession:
        def get_credentials(self):
            return SimpleNamespace(get_frozen_credentials=lambda: SimpleNamespace(access_key="akid"))

    monkeypatch.setattr(cloudwatch_mod, "_otlp_log_exporter_class", lambda: FakeExporter)

    handle = cloudwatch_mod.configure_cloudwatch_log_export(
        service_credential="sandbox-credential",
        region="us-west-2",
        log_group="/databricks/test",
        log_stream="release-gate-1",
        logger_name="pyspark.otel.test.cloudwatch",
        boto3_session=FakeSession(),
    )
    try:
        assert handle.endpoint == "https://logs.us-west-2.amazonaws.com/v1/logs"
        assert captured["endpoint"] == "https://logs.us-west-2.amazonaws.com/v1/logs"
        assert captured["headers"] == {
            "x-aws-log-group": "/databricks/test",
            "x-aws-log-stream": "release-gate-1",
        }
        assert isinstance(captured["session"].auth, cloudwatch_mod._CloudWatchSigV4Auth)
    finally:
        handle.close()

    assert captured["shutdown"] is True


def test_ensure_cloudwatch_log_destination_ignores_existing_resources():
    calls = []

    class AlreadyExists(Exception):
        response = {"Error": {"Code": "ResourceAlreadyExistsException"}}

    class FakeClient:
        def create_log_group(self, **kwargs):
            calls.append(("group", kwargs))
            raise AlreadyExists()

        def create_log_stream(self, **kwargs):
            calls.append(("stream", kwargs))
            raise AlreadyExists()

    cloudwatch_mod.ensure_cloudwatch_log_destination(
        FakeClient(),
        log_group="/databricks/test",
        log_stream="stream",
    )

    assert calls == [
        ("group", {"logGroupName": "/databricks/test"}),
        ("stream", {"logGroupName": "/databricks/test", "logStreamName": "stream"}),
    ]


def test_wait_for_cloudwatch_log_event_finds_marker():
    class FakeClient:
        def filter_log_events(self, **kwargs):
            assert kwargs["logGroupName"] == "/databricks/test"
            assert kwargs["logStreamNames"] == ["stream"]
            return {
                "events": [
                    {"eventId": "1", "message": "before"},
                    {"eventId": "2", "message": "release gate cloudwatch marker"},
                ]
            }

    event = cloudwatch_mod.wait_for_cloudwatch_log_event(
        FakeClient(),
        log_group="/databricks/test",
        log_stream="stream",
        marker="cloudwatch marker",
        timeout_seconds=1,
        poll_seconds=0.01,
    )

    assert event["eventId"] == "2"


def test_wait_for_cloudwatch_log_event_fails_when_marker_is_missing():
    class FakeClient:
        def filter_log_events(self, **kwargs):
            return {"events": []}

    with pytest.raises(AssertionError, match="CloudWatch log marker did not appear"):
        cloudwatch_mod.wait_for_cloudwatch_log_event(
            FakeClient(),
            log_group="/databricks/test",
            log_stream="stream",
            marker="missing",
            timeout_seconds=0.01,
            poll_seconds=0.01,
        )
