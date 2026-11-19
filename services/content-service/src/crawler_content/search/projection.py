"""Index committed Content projections with fetch-attempt fencing."""

from collections.abc import Mapping

from elasticsearch import ApiError

from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.types import PreparedPage
from crawler_content.search.client import SearchClient


class ProjectionStateError(RuntimeError):
    """The authoritative page cannot produce the requested projection."""


class SearchProjection:
    """Read committed page state before sending a projection to Elasticsearch."""

    def __init__(self, persistence: ContentPersistence, search: SearchClient) -> None:
        self._persistence = persistence
        self._search = search

    async def upsert(self, page: PreparedPage) -> None:
        committed = await self._persistence.load_page(page.page_id)
        if committed is None:
            raise ProjectionStateError("Page does not exist in authoritative storage")
        if committed.fetch_attempt > page.fetch_attempt:
            return
        if committed.fetch_attempt != page.fetch_attempt:
            raise ProjectionStateError("Fetch attempt is not the current stored generation")
        if committed.state not in {"indexing_pending", "indexed"} or committed.title is None or committed.text is None:
            raise ProjectionStateError("Page is not available for indexing")

        document: dict[str, object] = {
            "page_id": str(committed.page_id), "crawl_id": str(committed.crawl_id),
            "url": committed.url, "title": committed.title, "text": committed.text,
            "keywords": [item.term for item in committed.keywords],
        }
        try:
            await self._search.index_document(committed.page_id, committed.fetch_attempt, document)
        except ApiError as error:
            body = error.body
            info = body.get("error") if isinstance(body, Mapping) else None
            if (error.status_code != 409 or not isinstance(info, Mapping)
                    or info.get("type") != "version_conflict_engine_exception"):
                raise
            latest = await self._persistence.load_page(committed.page_id)
            if latest is None or latest.fetch_attempt <= committed.fetch_attempt:
                raise
