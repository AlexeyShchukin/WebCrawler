"""Orchestrate durable extraction, projection and finalization."""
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

