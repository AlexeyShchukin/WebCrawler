"""Orchestrate durable extraction, projection and finalization."""
import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from enum import StrEnum

from crawler_contracts import PageFetchedEvent

from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.extraction import UnsupportedContentTypeError
from crawler_content.domain.keywords import score_keywords
from crawler_content.domain.types import ExtractedPage, PreparedPage
from crawler_content.failures import (
    ContentParsingError,
    FailureDisposition,
    classify_failure,
)
from crawler_content.search.projection import (
    ProjectionDocumentRejected,
    ProjectionTerminalState,
    SearchProjection,
)
from crawler_content.storage import ObjectNotFoundError, ObjectStorage, StorageSizeError

logger = logging.getLogger(__name__)


def _log_document_failure(event: PageFetchedEvent, stage: str, category: str) -> None:
    fields = {"event_id": str(event.event_id), "crawl_id": str(event.crawl_id), "url_id": str(event.url_id),
              "stage": stage, "failure_category": category}
    logger.warning("content_failure event_id=%s crawl_id=%s url_id=%s stage=%s failure_category=%s",
                   fields["event_id"], fields["crawl_id"], fields["url_id"], stage, category, extra=fields)


class ProcessingResult(StrEnum):
    COMPLETED = "completed"
    IGNORED = "ignored"
    FINAL_FAILED = "final_failed"


class ContentProcessor:
    """Coordinate processing while keeping PostgreSQL authoritative."""

    def __init__(self, persistence: ContentPersistence, storage: ObjectStorage,
                 projection: SearchProjection,
                 extract: Callable[[bytes, str, str], Awaitable[ExtractedPage]],
                 keyword_limit: int) -> None:
        if keyword_limit <= 0:
            raise ValueError("Keyword limit must be positive")
        self._persistence = persistence
        self._storage = storage
        self._projection = projection
        self._extract = extract
        self._keyword_limit = keyword_limit

    async def _failure(self, event: PageFetchedEvent, error: Exception) -> PreparedPage | None:
        decision = classify_failure(error)
        if decision.disposition != FailureDisposition.FINAL or decision.category is None:
            raise error
        _log_document_failure(event, "extraction", decision.category.value)
        return await self._persistence.fail_extraction(event, decision.category, decision.detail)

    @staticmethod
    def _settled_result(state: str) -> ProcessingResult:
        if state == "indexed":
            return ProcessingResult.COMPLETED
        if state == "failed":
            return ProcessingResult.FINAL_FAILED
        if state == "stale":
            return ProcessingResult.IGNORED
        raise RuntimeError("Unexpected projection settlement state")

    async def process(self, event: PageFetchedEvent) -> ProcessingResult:
        started = time.monotonic()
        failure_category = "none"
        outcome = "error"
        try:
            result = await self._process(event)
            outcome = result.value
            if result == ProcessingResult.FINAL_FAILED:
                failure_category = "final"
            return result
        except asyncio.CancelledError:
            outcome = "cancelled"
            failure_category = "cancelled"
            raise
        except Exception as error:
            failure_category = classify_failure(error).disposition.value
            raise
        finally:
            duration = round((time.monotonic() - started) * 1000, 3)
            fields = {"event_id": str(event.event_id), "crawl_id": str(event.crawl_id),
                      "url_id": str(event.url_id), "stage": "content", "duration_ms": duration,
                      "failure_category": failure_category, "outcome": outcome}
            level = logging.WARNING if failure_category not in {"none", "cancelled"} else logging.INFO
            logger.log(level,
                       "content_processing event_id=%s crawl_id=%s url_id=%s stage=%s duration_ms=%s "
                       "failure_category=%s outcome=%s",
                       fields["event_id"], fields["crawl_id"], fields["url_id"], fields["stage"],
                       duration, failure_category, outcome, extra=fields)

    async def _process(self, event: PageFetchedEvent) -> ProcessingResult:
        known, page = await self._persistence.claim_existing(event)
        if known and page is None:
            return ProcessingResult.IGNORED
        if not known:
            try:
                body = await self._storage.read(event.content_ref)
                extracted = await self._extract(body, event.content_type, str(event.final_url))
                keywords = score_keywords(extracted.title, extracted.text, self._keyword_limit)
            except (
                    ObjectNotFoundError,
                    StorageSizeError,
                    UnsupportedContentTypeError,
                    ContentParsingError
            ) as error:
                page = await self._failure(event, error)
            else:
                page = await self._persistence.prepare(event, extracted, keywords)
            if page is None:
                return ProcessingResult.IGNORED
        assert isinstance(page, PreparedPage)
        if page.state == "indexed":
            return ProcessingResult.COMPLETED
        if page.state == "failed":
            return ProcessingResult.FINAL_FAILED
        try:
            token = await self._projection.upsert(page)
        except ProjectionTerminalState as error:
            return self._settled_result(error.state)
        except ProjectionDocumentRejected as error:
            if error.decision.category is None:
                raise RuntimeError("Document rejection lacks a failure category") from error
            _log_document_failure(event, "indexing", error.decision.category.value)
            state = await self._persistence.fail_indexing(
                error.token,
                error.decision.category,
                error.decision.detail
            )
            return self._settled_result(state)
        if token is None:
            return ProcessingResult.IGNORED
        state = await self._persistence.complete(
            token.page_id,
            token.fetch_attempt,
            projection_version=token.projection_version,
        )
        return self._settled_result(state)

