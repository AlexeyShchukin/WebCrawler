"""Atomic persistence and replay of extracted page generations."""

import json
import re
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

from crawler_contracts import (
    FailureCategory,
    FailureStage,
    LinksExtractedEvent,
    PageFailedEvent,
    PageFetchedEvent,
    PageProcessedEvent,
)
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from crawler_content.domain.types import (
    LINKS_EVENT_MAX_BYTES,
    ExtractedPage,
    KeywordScore,
    PreparedPage,
    ProjectionToken,
)
from crawler_content.failures import ProjectionSuperseded
from crawler_content.models import (
    Keyword,
    OutboxEvent,
    Page,
    PageKeyword,
    ProcessedEvent,
)
from crawler_content.models.base import utc_now

_CONSUMER = "page.fetched.content"
_KEYWORD_BATCH_SIZE = 500
_SENSITIVE_URL = re.compile(r"(?i)\b(?:https?|s3)://\S+")
_SENSITIVE_VALUE = re.compile(r"(?i)\b(password|secret|token|access[_-]?key)\s*[=:]\s*\S+")


class ExistingGenerationError(RuntimeError):
    """An event conflicts with an existing event or page identity."""


def _check_identity(page: Page, event: PageFetchedEvent) -> None:
    if page.crawl_id != event.crawl_id:
        raise ExistingGenerationError("URL identity belongs to another crawl")
    if page.fetch_attempt == event.fetch_attempt and (
            page.url != str(event.final_url)
            or page.http_status != event.http_status
            or page.content_type != event.content_type
            or page.content_ref != event.content_ref
    ):
        raise ExistingGenerationError("Conflicting metadata for the same fetch attempt")


async def _check_marker(session: AsyncSession, event: PageFetchedEvent) -> bool:
    marker = await session.scalar(select(ProcessedEvent).where(
        ProcessedEvent.consumer_name == _CONSUMER,
        ProcessedEvent.event_id == event.event_id,
    ))
    if marker is not None and marker.received_event != event.model_dump(mode="json"):
        raise ExistingGenerationError("Event ID was reused with different data")
    return marker is not None


async def _record_marker(session: AsyncSession, event: PageFetchedEvent) -> None:
    marker = await session.scalar(
        pg_insert(ProcessedEvent).values(
            id=uuid4(), consumer_name=_CONSUMER, event_id=event.event_id,
            received_event=event.model_dump(mode="json"),
        ).on_conflict_do_nothing(index_elements=[ProcessedEvent.consumer_name, ProcessedEvent.event_id])
        .returning(ProcessedEvent.id)
    )
    if marker is None:
        await _check_marker(session, event)


def _safe_failure_detail(detail: str) -> str:
    # Callers must provide a controlled diagnostic, not raw external responses.
    safe = " ".join("".join(character if character.isprintable() else " " for character in detail).split())
    safe = _SENSITIVE_URL.sub("[url]", safe)
    safe = _SENSITIVE_VALUE.sub(r"\1=[redacted]", safe)
    return safe[:1000] or "Content processing failed"


async def _snapshot(session: AsyncSession, page: Page) -> PreparedPage:
    rows = (await session.execute(
        select(Keyword.normalized_term, PageKeyword.score)
        .join(PageKeyword, Keyword.id == PageKeyword.keyword_id)
        .where(PageKeyword.page_id == page.id)
        .order_by(PageKeyword.score.desc(), Keyword.normalized_term)
    )).all()
    return PreparedPage(
        page_id=page.id,
        crawl_id=page.crawl_id,
        url_id=page.url_id,
        fetch_attempt=page.fetch_attempt,
        projection_version=page.projection_version,
        source_event_id=page.source_event_id,
        url=page.url,
        http_status=page.http_status,
        content_type=page.content_type,
        content_ref=page.content_ref,
        fetched_at=page.fetched_at,
        state=page.processing_state,
        title=page.title,
        text=page.text,
        canonical_url=page.canonical_url,
        links=tuple(page.extracted_links or ()),
        keywords=tuple(KeywordScore(term, score) for term, score in rows),
        title_truncated=page.title_truncated,
        text_truncated=page.text_truncated,
        links_truncated=page.links_truncated,
    )


async def _get_keyword_ids(session: AsyncSession, terms: list[str]) -> dict[str, UUID]:
    rows = await session.execute(
        select(Keyword.normalized_term, Keyword.id)
        .where(Keyword.normalized_term.in_(terms))
    )
    return dict(rows.all())


class ContentPersistence:
    """Persist and resume page data using Content's local event ledger."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    @asynccontextmanager
    async def maintenance(self, page_ids: Iterable[UUID]) -> AsyncIterator[AsyncSession]:
        """Lock the complete maintenance scope before exposing a clean session."""
        ordered_ids = sorted(set(page_ids))
        async with self._sessions() as session, session.begin():
            with session.no_autoflush:
                await session.execute(text(
                    "SELECT public.begin_keyword_maintenance(CAST(:page_ids AS uuid[]))"
                ), {"page_ids": ordered_ids})
            yield session

    async def claim_existing(self, event: PageFetchedEvent) -> tuple[bool, PreparedPage | None]:
        """Record duplicates and stale inputs without rereading object storage."""
        async with self._sessions() as session, session.begin():
            page = await session.scalar(select(Page).where(Page.url_id == event.url_id).with_for_update())
            await _check_marker(session, event)
            if page is None:
                return False, None
            _check_identity(page, event)
            if event.fetch_attempt > page.fetch_attempt:
                return False, None
            await _record_marker(session, event)
            if event.fetch_attempt < page.fetch_attempt:
                return True, None
            return True, await _snapshot(session, page)

    async def fail_extraction(
            self, event: PageFetchedEvent, category: FailureCategory, detail: str,
    ) -> PreparedPage | None:
        """Resolve extraction failure against the locked, current page generation."""
        detail = _safe_failure_detail(detail)
        async with self._sessions() as session, session.begin():
            inserted = await session.scalar(
                pg_insert(Page).values(
                    id=uuid4(),
                    url_id=event.url_id,
                    crawl_id=event.crawl_id,
                    fetch_attempt=event.fetch_attempt,
                    source_event_id=event.event_id,
                    url=str(event.final_url),
                    http_status=event.http_status,
                    content_type=event.content_type,
                    content_ref=event.content_ref,
                    fetched_at=event.created_at,
                    processing_state="failed",
                    error_category=category.value,
                    error_detail=detail,
                    title_truncated=False,
                    text_truncated=False,
                    links_truncated=False,
                ).on_conflict_do_nothing(index_elements=[Page.url_id]).returning(Page.id)
            )
            page = await session.scalar(select(Page).where(Page.url_id == event.url_id).with_for_update())
            if page is None:
                raise RuntimeError("Page disappeared while acquiring its lock")
            _check_identity(page, event)
            await _record_marker(session, event)
            if inserted is None:
                if event.fetch_attempt < page.fetch_attempt:
                    return None
                if event.fetch_attempt == page.fetch_attempt:
                    return await _snapshot(session, page)
                page.fetch_attempt, page.source_event_id = event.fetch_attempt, event.event_id
                page.url, page.http_status = str(event.final_url), event.http_status
                page.content_type, page.content_ref = event.content_type, event.content_ref
                page.fetched_at = event.created_at
                page.processing_state = "failed"
                page.error_category, page.error_detail = category.value, detail
                page.updated_at = utc_now()
                page.title, page.text, page.canonical_url, page.extracted_links = None, None, None, None
                page.title_truncated = page.text_truncated = page.links_truncated = False
                page.indexed_at = None
                await session.flush()
                await session.execute(text("""
                    SELECT public.replace_page_keywords(:page_id, ARRAY[]::uuid[], ARRAY[]::double precision[])
                """), {"page_id": page.id})
                await session.refresh(page, attribute_names=["projection_version"])
            failure = PageFailedEvent(
                crawl_id=event.crawl_id,
                url_id=event.url_id,
                fetch_attempt=event.fetch_attempt,
                stage=FailureStage.CONTENT,
                category=category,
                detail=detail,
            )
            session.add(OutboxEvent(
                event_id=failure.event_id,
                exchange_name="crawler.topic",
                routing_key="page.failed",
                payload=failure.model_dump(mode="json"),
                created_at=failure.created_at,
                publish_attempts=0,
            ))
            await session.flush()
            return await _snapshot(session, page)

    async def fail(self, event: PageFetchedEvent, category: FailureCategory, detail: str) -> None:
        """Retain the legacy extraction interface without bypassing projection settlement."""
        if category == FailureCategory.INDEXING:
            raise ValueError("Indexing failures require a sent token; use fail_indexing")
        await self.fail_extraction(event, category, detail)

    @staticmethod
    def _projection_guard(page: Page | None, token: ProjectionToken) -> str:
        if page is None:
            raise ExistingGenerationError("Page does not exist")
        if page.fetch_attempt > token.fetch_attempt:
            return "stale"
        if page.fetch_attempt < token.fetch_attempt:
            raise ExistingGenerationError("Fetch attempt is not the current stored generation")
        if page.projection_version < token.projection_version:
            raise ExistingGenerationError("Projection version regressed")
        if page.processing_state != "indexing_pending":
            return page.processing_state
        if page.projection_version > token.projection_version:
            raise ProjectionSuperseded(token)
        return "indexing_pending"

    async def fail_indexing(
            self,
            token: ProjectionToken,
            category: FailureCategory,
            detail: str
    ) -> str:
        """Settle a document rejection only for the exact sent projection."""
        async with self._sessions() as session, session.begin():
            page = await session.scalar(select(Page).where(Page.id == token.page_id).with_for_update())
            outcome = self._projection_guard(page, token)
            if outcome != "indexing_pending":
                return outcome
            detail = _safe_failure_detail(detail)
            page.processing_state = "failed"
            page.error_category, page.error_detail = category.value, detail
            page.updated_at = utc_now()
            failure = PageFailedEvent(
                crawl_id=page.crawl_id,
                url_id=page.url_id,
                fetch_attempt=page.fetch_attempt,
                stage=FailureStage.CONTENT,
                category=category,
                detail=detail,
            )
            session.add(OutboxEvent(
                event_id=failure.event_id,
                exchange_name="crawler.topic",
                routing_key="page.failed",
                payload=failure.model_dump(mode="json"),
                created_at=failure.created_at,
                publish_attempts=0,
            ))
            return "failed"

    async def complete(self, page_id: UUID, fetch_attempt: int, *, projection_version: int) -> str:
        """Atomically finalize a successfully indexed generation and its events."""
        async with self._sessions() as session, session.begin():
            page = await session.scalar(select(Page).where(Page.id == page_id).with_for_update())
            outcome = self._projection_guard(page, ProjectionToken(
                page_id,
                fetch_attempt,
                projection_version
            ))
            if outcome != "indexing_pending":
                return outcome
            if page is None:
                raise ExistingGenerationError("Page does not exist")
            if fetch_attempt < page.fetch_attempt:
                return "stale"
            if fetch_attempt > page.fetch_attempt:
                raise ExistingGenerationError("Fetch attempt is not the current stored generation")
            if page.processing_state != "indexing_pending":
                return page.processing_state

            links = LinksExtractedEvent(
                crawl_id=page.crawl_id, url_id=page.url_id, fetch_attempt=page.fetch_attempt,
                links=tuple(page.extracted_links or ()),
            )
            processed = PageProcessedEvent(
                crawl_id=page.crawl_id, url_id=page.url_id,
                fetch_attempt=page.fetch_attempt, page_id=page.id,
            )
            links_payload = links.model_dump(mode="json")
            wire_size = len(json.dumps(
                links_payload,
                ensure_ascii=True,
                separators=(",", ":")
            ).encode("utf-8"))
            if wire_size > LINKS_EVENT_MAX_BYTES:
                raise ValueError("links.extracted payload exceeds size limit")
            page.processing_state = "indexed"
            page.indexed_at = utc_now()
            page.updated_at = page.indexed_at
            session.add_all([
                OutboxEvent(
                    event_id=links.event_id,
                    exchange_name="crawler.topic",
                    routing_key="links.extracted",
                    payload=links_payload,
                    created_at=links.created_at,
                    publish_attempts=0
                ),
                OutboxEvent(
                    event_id=processed.event_id,
                    exchange_name="crawler.topic",
                    routing_key="page.processed",
                    payload=processed.model_dump(mode="json"),
                    created_at=processed.created_at,
                    publish_attempts=0
                ),
            ])
            return "indexed"

    async def load_page(self, page_id: UUID) -> PreparedPage | None:
        """Lock the page while reading its generation and associated keywords.

        Both reads must observe the same generation when a concurrent prepare
        replaces the page and its keyword relations in another transaction.
        """
        async with self._sessions() as session, session.begin():
            page = await session.scalar(select(Page).where(Page.id == page_id).with_for_update())
            return await _snapshot(session, page) if page is not None else None

    async def load(self, event: PageFetchedEvent) -> PreparedPage | None:
        """Read an existing matching generation without updating state."""
        async with self._sessions() as session, session.begin():
            page = await session.scalar(
                select(Page)
                .where(Page.url_id == event.url_id)
                .with_for_update()
            )
            await _check_marker(session, event)
            if page is None:
                return None
            _check_identity(page, event)
            if page.fetch_attempt != event.fetch_attempt:
                return None
            return await _snapshot(session, page)

    async def prepare(
            self,
            event: PageFetchedEvent,
            extracted: ExtractedPage,
            keywords: tuple[KeywordScore, ...]
    ) -> PreparedPage | None:
        """Save a new generation, resume a duplicate, or ignore a stale event."""
        async with self._sessions() as session, session.begin():
            page_id = await session.scalar(
                pg_insert(Page).values(
                    id=uuid4(),
                    url_id=event.url_id,
                    crawl_id=event.crawl_id,
                    fetch_attempt=event.fetch_attempt,
                    source_event_id=event.event_id,
                    url=str(event.final_url),
                    http_status=event.http_status,
                    content_type=event.content_type,
                    content_ref=event.content_ref,
                    fetched_at=event.created_at,
                    title=extracted.title,
                    text=extracted.text,
                    canonical_url=extracted.canonical_url,
                    extracted_links=list(extracted.links),
                    processing_state="indexing_pending",
                    title_truncated=extracted.title_truncated,
                    text_truncated=extracted.text_truncated,
                    links_truncated=extracted.links_truncated,
                ).on_conflict_do_nothing(index_elements=[Page.url_id]).returning(Page.id)
            )
            page = await session.scalar(
                select(Page)
                .where(Page.url_id == event.url_id)
                .with_for_update()
            )
            if page is None:
                raise RuntimeError("Page disappeared while acquiring its lock")
            _check_identity(page, event)
            await _record_marker(session, event)

            if page_id is None:
                if event.fetch_attempt < page.fetch_attempt:
                    return None
                if event.fetch_attempt == page.fetch_attempt:
                    return await _snapshot(session, page)
                page.fetch_attempt = event.fetch_attempt
                page.source_event_id = event.event_id
                page.url = str(event.final_url)
                page.http_status = event.http_status
                page.content_type = event.content_type
                page.content_ref = event.content_ref
                page.fetched_at = event.created_at
                page.title = extracted.title
                page.text = extracted.text
                page.canonical_url = extracted.canonical_url
                page.extracted_links = list(extracted.links)
                page.title_truncated = extracted.title_truncated
                page.text_truncated = extracted.text_truncated
                page.links_truncated = extracted.links_truncated
                page.processing_state = "indexing_pending"
                page.indexed_at = None
                page.error_category = None
                page.error_detail = None
                page.updated_at = utc_now()
            ordered = sorted(keywords, key=lambda entry: entry.term)
            terms = [item.term for item in ordered]
            if len(set(terms)) != len(terms):
                raise ValueError("duplicate keyword terms")
            all_keyword_ids: dict[str, UUID] = {}
            for start in range(0, len(ordered), _KEYWORD_BATCH_SIZE):
                batch = ordered[start:start + _KEYWORD_BATCH_SIZE]
                batch_terms = [item.term for item in batch]
                await session.execute(
                    pg_insert(Keyword)
                    .values([{"id": uuid4(), "normalized_term": term} for term in batch_terms])
                    .on_conflict_do_nothing(index_elements=[Keyword.normalized_term])
                )
                keyword_ids = await _get_keyword_ids(session, batch_terms)
                if (
                        set(keyword_ids) != set(batch_terms)
                        or any(value is None for value in keyword_ids.values())
                ):
                    raise RuntimeError("Missing keyword IDs after dictionary upsert")
                all_keyword_ids.update(keyword_ids)

            await session.flush()
            await session.execute(text("""
                SELECT public.replace_page_keywords(
                    :page_id, CAST(:keyword_ids AS uuid[]), CAST(:scores AS double precision[]))
            """), {
                "page_id": page.id,
                "keyword_ids": [all_keyword_ids[item.term] for item in ordered],
                "scores": [item.score for item in ordered],
            })
            await session.refresh(page, attribute_names=["projection_version"])

            result = await _snapshot(session, page)
        return result
