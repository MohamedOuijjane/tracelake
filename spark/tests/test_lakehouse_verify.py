"""The canonical Trino verifier never lets response data choose a network origin."""

import io
import json
from unittest.mock import MagicMock, call

import pytest
from jobs import lakehouse_verify as verify

ORIGIN = "http://trino:8080"
PAGE = ORIGIN + "/v1/statement/queued/query_1/token/1"


class Response(io.BytesIO):
    def __init__(self, data, status=200, location=None):
        super().__init__(json.dumps(data).encode())
        self.status = status
        self.headers = {"Location": location} if location else {}


@pytest.fixture
def transport(monkeypatch):
    connection = MagicMock()
    factory = MagicMock(return_value=connection)
    monkeypatch.setattr(verify.http.client, "HTTPConnection", factory)
    monkeypatch.setattr(verify.time, "sleep", lambda seconds: None)
    return factory, connection


@pytest.mark.parametrize("endpoint", [ORIGIN, ORIGIN + "/"])
def test_valid_pagination_uses_fixed_origin_and_preserves_rows(transport, endpoint):
    factory, connection = transport
    second = ORIGIN + "/v1/statement/executing/query_1/token/2?binaryResults=false"
    connection.getresponse.side_effect = [
        Response({"nextUri": PAGE}),
        Response({"data": [[1]], "nextUri": second}),
        Response({"data": [[2]]}),
    ]
    assert verify.query(endpoint, "SELECT 1") == [[1], [2]]
    factory.assert_called_once_with("trino", 8080, timeout=30)
    assert connection.request.call_args_list == [
        call(
            "POST",
            "/v1/statement",
            body=b"SELECT 1",
            headers={"X-Trino-User": "lakehouse-verification"},
        ),
        call(
            "GET",
            "/v1/statement/queued/query_1/token/1",
            body=None,
            headers={"X-Trino-User": "lakehouse-verification"},
        ),
        call(
            "GET",
            "/v1/statement/executing/query_1/token/2?binaryResults=false",
            body=None,
            headers={"X-Trino-User": "lakehouse-verification"},
        ),
    ]
    connection.close.assert_called_once()


HOSTILE = [
    "http://evil.example:8080/v1/statement/x",
    "http://trino:8080.evil.example/v1/statement/x",
    "http://localhost:8080/v1/statement/x",
    "http://127.0.0.1:8080/v1/statement/x",
    "http://[::1]:8080/v1/statement/x",
    "http://10.0.0.1:8080/v1/statement/x",
    "http://169.254.169.254/latest/meta-data/",
    "http://minio:9000/v1/statement/x",
    "https://trino:8080/v1/statement/x",
    "file:///etc/passwd",
    "http://trino:8081/v1/statement/x",
    "http://trino/v1/statement/x",
    "http://user:secret@trino:8080/v1/statement/x",
    "http://trino:8080@evil.example/v1/statement/x",
]
MALFORMED = [
    None,
    "",
    "//trino:8080/v1/statement/x",
    " http://trino:8080/v1/statement/x",
    "http://trino:8080/v1/statement/\\evil",
    "http://trino:8080/v1/statement/x\r\nHost: evil.example",
    "http://[trino:8080/v1/statement/x",
    "http://trino:99999/v1/statement/x",
    "http://trino:invalid/v1/statement/x",
    "http://trino:8080/v1/statement/%GG",
    "http://trino:8080/v1/statement/x#fragment",
    "http://trino:8080/v1/statement/x#",
]


@pytest.mark.parametrize("url", HOSTILE + MALFORMED)
def test_initial_endpoint_is_rejected_before_connecting(transport, url):
    factory, connection = transport
    with pytest.raises(ValueError):
        verify.query(url, "SELECT 1")
    factory.assert_not_called()
    connection.request.assert_not_called()


@pytest.mark.parametrize(
    "url",
    HOSTILE
    + MALFORMED
    + [
        ORIGIN + "/admin",
        ORIGIN + "/v1/statement/%2e%2e/admin",
        ORIGIN + "/v1/statement/%0d%0aHost:evil",
        ORIGIN + "/v1/statement/x?token=%0d%0aevil",
    ],
)
def test_hostile_page_is_rejected_before_another_request(transport, url):
    factory, connection = transport
    connection.getresponse.return_value = Response({"nextUri": url})
    with pytest.raises(ValueError):
        verify.query(ORIGIN, "SELECT 1")
    factory.assert_called_once_with("trino", 8080, timeout=30)
    assert connection.request.call_count == 1
    connection.close.assert_called_once()


@pytest.mark.parametrize("endpoint", [ORIGIN + "/admin", ORIGIN + "?x=1", ORIGIN + "/?"])
def test_endpoint_path_and_query_are_rejected(transport, endpoint):
    factory, _ = transport
    with pytest.raises(ValueError):
        verify.query(endpoint, "SELECT 1")
    factory.assert_not_called()


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
@pytest.mark.parametrize("on_page", [False, True])
def test_http_redirects_are_never_followed(transport, status, on_page):
    _, connection = transport
    responses = [Response({"nextUri": PAGE})] if on_page else []
    responses.append(Response({}, status, "http://169.254.169.254/latest/meta-data/"))
    connection.getresponse.side_effect = responses
    with pytest.raises(RuntimeError, match="redirects are not allowed"):
        verify.query(ORIGIN, "SELECT 1")
    assert connection.request.call_count == 1 + int(on_page)
    connection.close.assert_called_once()


def test_trino_errors_are_reported(transport):
    _, connection = transport
    connection.getresponse.return_value = Response({"error": {"message": "table unavailable"}})
    with pytest.raises(RuntimeError, match="table unavailable"):
        verify.query(ORIGIN, "SELECT 1")
    connection.close.assert_called_once()


@pytest.mark.parametrize("status", [401, 500])
def test_http_errors_fail_closed(transport, status):
    _, connection = transport
    connection.getresponse.return_value = Response({}, status)
    with pytest.raises(RuntimeError, match=f"HTTP request failed: {status}"):
        verify.query(ORIGIN, "SELECT 1")
    connection.close.assert_called_once()


def test_invalid_cli_origin_fails_before_spark_startup(monkeypatch):
    import sys

    spark = MagicMock()
    monkeypatch.setattr(verify, "get_spark", spark)
    monkeypatch.setattr(sys, "argv", ["lakehouse_verify", "--trino-url", "http://localhost:8082"])
    with pytest.raises(ValueError, match="trusted origin"):
        verify.main()
    spark.assert_not_called()
