"""Index committed Content projections with fetch-attempt fencing."""

from collections.abc import Mapping

from elasticsearch import ApiError

from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.types import PreparedPage, ProjectionToken
from crawler_content.failures import FailureDecision, ProjectionSuperseded
from crawler_content.search.client import (
    InvalidIndexResponseError,
    SearchClient,
    SearchDocumentRejected,
)
from crawler_content.search.document import build_search_document


class ProjectionStateError(RuntimeError):
    """The authoritative page cannot produce the requested projection."""


class ProjectionTerminalState(ProjectionStateError):
    """A matching attempt has already reached a terminal state."""

    def __init__(self, state: str) -> None:
        super().__init__("Projection reached a terminal state")
        self.state = state


class ProjectionDocumentRejected(Exception):
    """A document-specific rejection bound to the exact attempted projection."""

    def __init__(self, token: ProjectionToken, decision: FailureDecision) -> None:
        super().__init__("Search index rejected the projection")
        self.token = token
        self.decision = decision


class SearchProjection:
    """Read committed page state before sending a projection to Elasticsearch."""

    def __init__(self, persistence: ContentPersistence, search: SearchClient) -> None:
        self._persistence = persistence
        self._search = search

    async def upsert(self, page: PreparedPage) -> ProjectionToken | None:
        committed = await self._persistence.load_page(page.page_id)
        if committed is None:
            raise ProjectionStateError("Page does not exist in authoritative storage")
        if committed.fetch_attempt > page.fetch_attempt:
            return
        if committed.fetch_attempt != page.fetch_attempt:
            raise ProjectionStateError("Fetch attempt is not the current stored generation")
        if committed.projection_version < page.projection_version:
            raise ProjectionStateError("Projection version regressed")
        if committed.state in {"indexed", "failed"}:
            raise ProjectionTerminalState(committed.state)
        if committed.state != "indexing_pending" or committed.title is None or committed.text is None:
            raise ProjectionStateError("Page is not available for indexing")

        token = ProjectionToken(committed.page_id, committed.fetch_attempt, committed.projection_version)
        document = build_search_document(
            committed.page_id, committed.crawl_id, committed.url, committed.title,
            committed.text, (item.term for item in committed.keywords),
        )
        try:
            await self._search.index_document(committed.page_id, committed.projection_version, document)
        except SearchDocumentRejected as error:
            raise ProjectionDocumentRejected(token, error.decision) from error
        except ApiError as error:
            body = error.body
            info = body.get("error") if isinstance(body, Mapping) else None
            if (error.status_code != 409 or not isinstance(info, Mapping)
                    or info.get("type") != "version_conflict_engine_exception"):
                raise
            indexed = await self._search.get_document(committed.page_id)
            indexed_version = indexed["_version"]
            if indexed_version == committed.projection_version:
                if indexed["_source"] == document:
                    return token
                raise InvalidIndexResponseError("Elasticsearch projection differs at the same version") from error
            latest = await self._persistence.load_page(committed.page_id)
            if (not isinstance(indexed_version, int) or latest is None
                    or indexed_version <= committed.projection_version
                    or latest.projection_version < indexed_version):
                raise
            if latest.fetch_attempt == committed.fetch_attempt and latest.state == "indexing_pending":
                raise ProjectionSuperseded(token) from error
            if latest.fetch_attempt == committed.fetch_attempt and latest.state in {"indexed", "failed"}:
                raise ProjectionTerminalState(latest.state) from error
            if latest.fetch_attempt <= committed.fetch_attempt:
                raise
            return None
        return token
