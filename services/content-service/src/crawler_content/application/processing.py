"""Orchestrate durable extraction, projection and finalization."""
from collections.abc import Awaitable, Callable
from enum import StrEnum

from crawler_contracts import PageFetchedEvent
from elasticsearch import ApiError

from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.extraction import UnsupportedContentTypeError
from crawler_content.domain.keywords import score_keywords
from crawler_content.domain.types import ExtractedPage, PreparedPage
from crawler_content.failures import (
    ContentParsingError,
    FailureDisposition,
    classify_failure,
)
from crawler_content.search.projection import ProjectionStateError, SearchProjection
from crawler_content.storage import ObjectNotFoundError, ObjectStorage, StorageSizeError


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

    async def _result(self, event: PageFetchedEvent) -> ProcessingResult:
        page = await self._persistence.load(event)
        if page is None:
            return ProcessingResult.IGNORED
        if page.state == "indexed":
            return ProcessingResult.COMPLETED
        if page.state == "failed":
            return ProcessingResult.FINAL_FAILED
        raise RuntimeError("Current page is not in a terminal state")

    async def _failure(self, event: PageFetchedEvent, error: Exception) -> ProcessingResult:
        decision = classify_failure(error)
        if decision.disposition != FailureDisposition.FINAL or decision.category is None:
            raise error
        await self._persistence.fail(event, decision.category, decision.detail)
        return await self._result(event)

    async def process(self, event: PageFetchedEvent) -> ProcessingResult:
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
                return await self._failure(event, error)
            page = await self._persistence.prepare(event, extracted, keywords)
            if page is None:
                return ProcessingResult.IGNORED
        assert isinstance(page, PreparedPage)
        if page.state == "indexed":
            return ProcessingResult.COMPLETED
        if page.state == "failed":
            return ProcessingResult.FINAL_FAILED
        try:
            await self._projection.upsert(page)
        except ProjectionStateError:
            latest = await self._persistence.load(event)
            if latest is None:
                return ProcessingResult.IGNORED
            if latest.state == "failed":
                return ProcessingResult.FINAL_FAILED
            raise
        except ApiError as error:
            return await self._failure(event, error)
        await self._persistence.complete(page.page_id, page.fetch_attempt)
        return await self._result(event)

