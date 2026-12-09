"""Classify processing failures without exposing untrusted exception details."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum

from botocore.exceptions import ClientError
from crawler_contracts import FailureCategory
from elastic_transport import ConnectionError as ElasticConnectionError
from elastic_transport import ConnectionTimeout as ElasticConnectionTimeout
from elasticsearch import ApiError
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from crawler_content.domain.extraction import UnsupportedContentTypeError
from crawler_content.domain.types import ProjectionToken
from crawler_content.storage import (
    ObjectNotFoundError,
    StorageConnectionError,
    StorageSizeError,
    StorageTimeoutError,
)


class ContentParsingError(Exception):
    """The HTML parser could not process this document."""


class ProjectionSuperseded(Exception):
    """A newer pending projection must be retried from committed state."""

    def __init__(self, token: ProjectionToken) -> None:
        super().__init__("Projection changed before settlement")
        self.token = token


class FailureDisposition(StrEnum):
    FINAL = "final"
    RETRYABLE = "retryable"
    OPERATOR = "operator"


@dataclass(frozen=True, slots=True)
class FailureDecision:
    disposition: FailureDisposition
    category: FailureCategory | None = None
    detail: str = ""


def classify_failure(error: Exception) -> FailureDecision:
    """Return a final category only for confirmed, document-specific failures."""
    if isinstance(error, ProjectionSuperseded):
        return FailureDecision(FailureDisposition.RETRYABLE)
    final = (
        (ObjectNotFoundError, FailureCategory.INTERNAL, "Stored content was not found"),
        (StorageSizeError, FailureCategory.RESPONSE_TOO_LARGE, "Stored content exceeds the size limit"),
        (UnsupportedContentTypeError, FailureCategory.UNSUPPORTED_CONTENT, "Unsupported content type"),
        (ContentParsingError, FailureCategory.PARSING, "Content could not be parsed"),
    )
    for error_type, category, detail in final:
        if isinstance(error, error_type):
            return FailureDecision(FailureDisposition.FINAL, category, detail)
    if isinstance(error, DBAPIError):
        sqlstate = getattr(error.orig, "sqlstate", None) or getattr(error.orig, "pgcode", None)
        if isinstance(sqlstate, str) and sqlstate:
            transient = sqlstate.startswith("08") or sqlstate in {
                "40001", "40P01", "55P03", "57014", "53000", "53100", "53200", "53300", "53400",
                "57P01", "57P02", "57P03",
            }
        else:
            transient = error.connection_invalidated or isinstance(error, (OperationalError, InterfaceError))
        return FailureDecision(FailureDisposition.RETRYABLE if transient else FailureDisposition.OPERATOR)
    if isinstance(error, ApiError):
        if error.status_code in {408, 429, 500, 502, 503, 504}:
            return FailureDecision(FailureDisposition.RETRYABLE)
        body = error.body
        info = body.get("error") if isinstance(body, Mapping) else None
        if (error.status_code == 400 and isinstance(info, Mapping)
                and info.get("type") == "document_parsing_exception"):
            return FailureDecision(FailureDisposition.FINAL, FailureCategory.INDEXING, "Search index rejected document")
        return FailureDecision(FailureDisposition.OPERATOR)
    if isinstance(error, ClientError):
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = error.response.get("Error", {}).get("Code")
        return FailureDecision(FailureDisposition.RETRYABLE if (
            status in {408, 429, 500, 502, 503, 504}
            or code in ("SlowDown", "RequestTimeout", "ServiceUnavailable")
        )
                               else FailureDisposition.OPERATOR)
    if isinstance(error, (StorageConnectionError, StorageTimeoutError, TimeoutError, PoolTimeoutError,
                          ElasticConnectionError, ElasticConnectionTimeout, OSError)):
        return FailureDecision(FailureDisposition.RETRYABLE)
    return FailureDecision(FailureDisposition.OPERATOR)
