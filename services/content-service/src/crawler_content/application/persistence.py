"""Atomic persistence and replay of extracted page generations."""

from uuid import UUID, uuid4

from crawler_contracts import PageFetchedEvent
from sqlalchemy import delete, insert, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from crawler_content.domain.types import ExtractedPage, KeywordScore, PreparedPage
from crawler_content.models import Keyword, Page, PageKeyword, ProcessedEvent
from crawler_content.models.base import utc_now

_CONSUMER = "page.fetched.content"
_KEYWORD_BATCH_SIZE = 500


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
            marker = await session.scalar(
                pg_insert(ProcessedEvent).values(
                    id=uuid4(), consumer_name=_CONSUMER, event_id=event.event_id,
                    received_event=event.model_dump(mode="json"),
                ).on_conflict_do_nothing(
                    index_elements=[ProcessedEvent.consumer_name, ProcessedEvent.event_id]
                )
                .returning(ProcessedEvent.id)
            )
            if marker is None:
                await _check_marker(session, event)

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
                await session.execute(delete(PageKeyword).where(PageKeyword.page_id == page.id))

            ordered = sorted(keywords, key=lambda entry: entry.term)
            terms = [item.term for item in ordered]
            if len(set(terms)) != len(terms):
                raise ValueError("duplicate keyword terms")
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
                await session.execute(insert(PageKeyword), [
                    {
                        "page_id": page.id,
                        "keyword_id": keyword_ids[item.term],
                        "score": item.score
                    }
                    for item in batch
                ])

            result = await _snapshot(session, page)
        return result
