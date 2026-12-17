"""Projection indexing uses committed state and protects newer attempts."""

from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch import ApiError

from crawler_content.domain.types import KeywordScore, PreparedPage
from crawler_content.failures import (
    FailureDisposition,
    ProjectionSuperseded,
    classify_failure,
)
from crawler_content.search.client import (
    InvalidIndexResponseError,
    SearchDocumentRejected,
)
from crawler_content.search.projection import (
    ProjectionDocumentRejected,
    ProjectionStateError,
    SearchProjection,
)


def prepared():
    return PreparedPage(page_id=uuid4(), crawl_id=uuid4(), url_id=uuid4(), fetch_attempt=1, projection_version=1, source_event_id=uuid4(),
                        url="https://example.test/", http_status=200, content_type="text/html", content_ref="opaque",
                        fetched_at=datetime.now(UTC), state="indexing_pending", title="Title", text="Committed text",
                        canonical_url=None, links=(), keywords=(KeywordScore("term", 1.0),), title_truncated=False,
                        text_truncated=False, links_truncated=False)


def conflict(error_type="version_conflict_engine_exception"):
    meta = ApiResponseMeta(409, "1.1", HttpHeaders(), 0.0, NodeConfig("http", "localhost", 9200))
    return ApiError(error_type, meta, {"error": {"type": error_type}, "status": 409})


@pytest.fixture
def adapters():
    db = MagicMock()
    db.load_page = AsyncMock()
    search = MagicMock()
    search.index_document = AsyncMock()
    search.get_document = AsyncMock(return_value={"_version": 2, "_source": {}})
    return db, search, SearchProjection(db, search)


@pytest.mark.asyncio
async def test_index_uses_committed_values_and_deterministic_identity(adapters):
    db, search, projection = adapters
    committed = replace(prepared(), projection_version=7)
    db.load_page.return_value = committed
    await projection.upsert(replace(committed, text="uncommitted"))
    db.load_page.assert_awaited_once_with(committed.page_id)
    search.index_document.assert_awaited_once_with(
        committed.page_id, 7, {"page_id": str(committed.page_id), "crawl_id": str(committed.crawl_id),
                               "url": committed.url, "title": "Title", "text": "Committed text",
                               "keywords": ["term"]})


@pytest.mark.asyncio
async def test_document_rejection_carries_reloaded_sent_version(adapters):
    db, search, projection = adapters
    caller = prepared()
    committed = replace(caller, projection_version=7)
    db.load_page.return_value = committed
    meta = ApiResponseMeta(400, "1.1", HttpHeaders(), 0.0, NodeConfig("http", "localhost", 9200))
    error = ApiError(
        "private details", meta, {"error": {"type": "document_parsing_exception"}},
    )
    search.index_document.side_effect = SearchDocumentRejected(classify_failure(error))
    with pytest.raises(ProjectionDocumentRejected) as caught:
        await projection.upsert(caller)
    assert caught.value.token.projection_version == 7
    assert caught.value.token.page_id == committed.page_id
    assert caught.value.token.fetch_attempt == committed.fetch_attempt
    assert caught.value.decision.disposition == FailureDisposition.FINAL
    assert "private details" not in str(caught.value)


@pytest.mark.asyncio
async def test_same_attempt_later_indexed_version_is_retryable(adapters):
    db, search, projection = adapters
    page = prepared()
    db.load_page.side_effect = [page, replace(page, projection_version=2)]
    search.index_document.side_effect = conflict()
    with pytest.raises(ProjectionSuperseded) as caught:
        await projection.upsert(page)
    assert classify_failure(caught.value).disposition == FailureDisposition.RETRYABLE
    assert caught.value.token.projection_version == page.projection_version


@pytest.mark.asyncio
async def test_lost_response_retry_uses_identical_document(adapters):
    db, search, projection = adapters
    page = prepared()
    db.load_page.return_value = page
    search.index_document.side_effect = [TimeoutError("lost"), None]
    with pytest.raises(TimeoutError):
        await projection.upsert(page)
    await projection.upsert(page)
    assert search.index_document.await_args_list[0] == search.index_document.await_args_list[1]


@pytest.mark.asyncio
async def test_stale_attempt_is_skipped_and_unallocated_attempt_rejected(adapters):
    db, search, projection = adapters
    page = prepared()
    db.load_page.return_value = replace(page, fetch_attempt=2)
    await projection.upsert(page)
    search.index_document.assert_not_awaited()
    db.load_page.return_value = page
    with pytest.raises(ProjectionStateError):
        await projection.upsert(replace(page, fetch_attempt=2))


@pytest.mark.asyncio
async def test_page_missing_from_authoritative_database_is_not_indexed(adapters):
    db, search, projection = adapters
    db.load_page.return_value = None
    with pytest.raises(ProjectionStateError):
        await projection.upsert(prepared())
    search.index_document.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("state,title,text", [("failed", "title", "text"), ("indexing_pending", None, "text"), ("indexing_pending", "title", None)])
async def test_incomplete_or_failed_projection_is_rejected(adapters, state, title, text):
    db, search, projection = adapters
    page = prepared()
    db.load_page.return_value = replace(page, state=state, title=title, text=text)
    with pytest.raises(ProjectionStateError):
        await projection.upsert(page)
    search.index_document.assert_not_awaited()


@pytest.mark.asyncio
async def test_conflict_is_ignored_only_after_database_proves_supersession(adapters):
    db, search, projection = adapters
    page = prepared()
    db.load_page.side_effect = [page, replace(page, fetch_attempt=2, projection_version=2)]
    search.index_document.side_effect = conflict()
    await projection.upsert(page)
    assert db.load_page.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("identical", [True, False])
async def test_same_version_conflict_checks_full_source(adapters, identical):
    db, search, projection = adapters
    page = prepared()
    db.load_page.return_value = page
    document = {"page_id": str(page.page_id), "crawl_id": str(page.crawl_id), "url": page.url,
                "title": page.title, "text": page.text, "keywords": ["term"]}
    search.get_document.return_value = {"_version": page.projection_version,
                                        "_source": document if identical else {**document, "text": "different"}}
    search.index_document.side_effect = conflict()
    if identical:
        token = await projection.upsert(page)
        assert (token.page_id, token.fetch_attempt, token.projection_version) == (
            page.page_id, page.fetch_attempt, page.projection_version,
        )
    else:
        with pytest.raises(InvalidIndexResponseError):
            await projection.upsert(page)


@pytest.mark.asyncio
@pytest.mark.parametrize("after", [None, 1, 0])
async def test_unproven_version_conflict_propagates(adapters, after):
    db, search, projection = adapters
    page = prepared()
    db.load_page.side_effect = [page, None if after is None else replace(page, fetch_attempt=after)]
    search.index_document.side_effect = conflict()
    with pytest.raises(ApiError):
        await projection.upsert(page)


@pytest.mark.asyncio
async def test_non_version_conflict_is_not_hidden(adapters):
    db, search, projection = adapters
    page = prepared()
    db.load_page.return_value = page
    search.index_document.side_effect = conflict("other_conflict")
    with pytest.raises(ApiError):
        await projection.upsert(page)
    assert db.load_page.await_count == 1
