"""Read authoritative indexed pages from Content-owned storage."""
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from crawler_content.models import Keyword, Page, PageKeyword
from crawler_content.schemas import _CANONICAL_URL_MAX_CHARS, KeywordItem, PageResponse


class ContentQueries:
    """Query page metadata and ordered keyword scores in one database snapshot."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_page(self, page_id: UUID) -> PageResponse | None:
        rows = (await self._session.execute(select(
            Page.id,
            Page.crawl_id,
            Page.url,
            Page.canonical_url,
            Page.title,
            Page.http_status,
            Page.content_type,
            Page.fetched_at,
            Page.indexed_at,
            Keyword.normalized_term,
            PageKeyword.score
        ).outerjoin(PageKeyword, PageKeyword.page_id == Page.id)
        .outerjoin(Keyword, Keyword.id == PageKeyword.keyword_id)
        .where(Page.id == page_id, Page.processing_state == "indexed")
        .order_by(PageKeyword.score.desc(), Keyword.normalized_term.asc())
        )).all()
        if not rows:
            return None
        first = rows[0]
        return PageResponse(
            page_id=first.id,
            crawl_id=first.crawl_id,
            url=first.url,
            canonical_url=(first.canonical_url if first.canonical_url is None
                           or len(first.canonical_url) <= _CANONICAL_URL_MAX_CHARS else None),
            title=first.title,
            http_status=first.http_status,
            content_type=first.content_type,
            fetched_at=first.fetched_at,
            indexed_at=first.indexed_at,
            keywords=[
                KeywordItem(term=row.normalized_term, score=row.score)
                for row in rows if row.normalized_term is not None
            ],
        )
