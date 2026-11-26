"""Content failure classification separates final and retryable outcomes."""

import pytest
from crawler_contracts import FailureCategory
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch import ApiError

from crawler_content.domain.extraction import UnsupportedContentTypeError
from crawler_content.failures import (
    ContentParsingError,
    FailureDisposition,
    classify_failure,
)
from crawler_content.storage import (
    ObjectNotFoundError,
    StorageAccessError,
    StorageConnectionError,
    StorageSizeError,
    StorageTimeoutError,
)


def api_error(status, error_type):
    meta = ApiResponseMeta(status, "1.1", HttpHeaders(), 0.0, NodeConfig("http", "localhost", 9200))
    return ApiError(error_type, meta, {"error": {"type": error_type}, "status": status})


@pytest.mark.parametrize("error,category", [
    (ObjectNotFoundError(), FailureCategory.INTERNAL),
    (StorageSizeError(), FailureCategory.RESPONSE_TOO_LARGE),
    (UnsupportedContentTypeError(), FailureCategory.UNSUPPORTED_CONTENT),
    (ContentParsingError(), FailureCategory.PARSING),
    (api_error(400, "document_parsing_exception"), FailureCategory.INDEXING),
])
def test_final_failures_have_sanitized_stable_categories(error, category):
    result = classify_failure(error)
    assert result.disposition is FailureDisposition.FINAL
    assert result.category is category
    assert result.detail and len(result.detail) <= 1000


@pytest.mark.parametrize("error", [StorageConnectionError(), StorageTimeoutError(), TimeoutError(),
                                    api_error(429, "too_many_requests"), api_error(503, "unavailable")])
def test_temporary_failures_do_not_become_terminal(error):
    result = classify_failure(error)
    assert result.disposition is FailureDisposition.RETRYABLE
    assert result.category is None


@pytest.mark.parametrize("error", [StorageAccessError(), RuntimeError("unexpected"),
                                    api_error(400, "illegal_argument_exception"), api_error(403, "security_exception")])
def test_configuration_and_unknown_errors_do_not_become_final(error):
    result = classify_failure(error)
    assert result.disposition is FailureDisposition.OPERATOR
    assert result.category is None

@pytest.mark.parametrize("code,status", [
    ("SlowDown", 400), ("RequestTimeout", 400), ("ServiceUnavailable", 400),
])
def test_known_s3_transient_codes_are_retryable_even_with_non_retryable_status(code, status):
    from botocore.exceptions import ClientError

    error = ClientError({"Error": {"Code": code, "Message": "secret"},
                         "ResponseMetadata": {"HTTPStatusCode": status}}, "GetObject")
    result = classify_failure(error)
    assert result.disposition is FailureDisposition.RETRYABLE
    assert result.detail == ""


@pytest.mark.parametrize("error_type,invalidated,expected", [
    ("DBAPIError", False, FailureDisposition.OPERATOR),
    ("DBAPIError", True, FailureDisposition.RETRYABLE),
    ("OperationalError", False, FailureDisposition.RETRYABLE),
])
def test_non_string_sqlstate_uses_connection_fallback(error_type, invalidated, expected):
    from sqlalchemy import exc

    original = Exception("secret")
    original.sqlstate = 123
    error = getattr(exc, error_type)("statement", {}, original, connection_invalidated=invalidated)
    result = classify_failure(error)
    assert result.disposition is expected
    assert result.detail == ""


def test_pool_timeout_is_retryable():
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    assert classify_failure(PoolTimeoutError("secret")).disposition is FailureDisposition.RETRYABLE


def test_mapper_parsing_error_requires_operator():
    result = classify_failure(api_error(400, "mapper_parsing_exception"))
    assert result.disposition is FailureDisposition.OPERATOR
    assert result.detail == ""


def test_elasticsearch_transport_timeout_is_retryable():
    from elastic_transport import ConnectionTimeout

    assert classify_failure(ConnectionTimeout("timeout")).disposition is FailureDisposition.RETRYABLE
