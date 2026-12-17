"""Search query construction and safe result projection."""
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from pydantic import ValidationError

from crawler_content.schemas import SearchQuery
from crawler_content.search.client import SearchClient


def response(page_id, crawl_id):
    return {"timed_out": False, "_shards": {"total": 1, "successful": 1, "failed": 0},
            "hits": {"total": {"value": 3, "relation": "eq"}, "hits": [{
        "_score": 1.5,
        "_source": {"page_id": str(page_id), "crawl_id": str(crawl_id),
                    "url": "https://example.test/", "title": "Title", "text": "secret source"},
    }]}}


@pytest.mark.asyncio
@pytest.mark.parametrize(("text", "expected_type", "expected_query"), [
    ("alpha beta", "best_fields", "alpha beta"),
    ('"alpha beta"', "phrase", "alpha beta"),
    ('"alpha" beta', "best_fields", '"alpha" beta'),
])
async def test_search_builds_bounded_query_and_returns_only_public_fields(text, expected_type, expected_query):
    page_id, crawl_id = uuid4(), uuid4()
    transport = AsyncMock()
    transport.search.return_value = response(page_id, crawl_id)
    result = await SearchClient(transport, "pages").search(SearchQuery(q=text, limit=3, offset=2, crawl_id=crawl_id))
    args = transport.search.await_args.kwargs
    assert args["query"]["bool"]["must"]["multi_match"] == {
        "query": expected_query, "type": expected_type, "fields": ["title^3", "text", "keywords"]}
    assert args["query"]["bool"]["filter"] == [{"term": {"crawl_id": str(crawl_id)}}]
    assert args["sort"] == [{"_score": "desc"}, {"page_id": "asc"}]
    assert (args["size"], args["from_"], args["track_total_hits"]) == (3, 2, True)
    assert result.total == 3 and result.items[0].page_id == page_id
    assert "text" not in result.items[0].model_dump()
    assert result.items[0].highlights is None


def test_empty_quoted_phrase_is_invalid():
    for value in ('""', '"   "'):
        with pytest.raises(ValidationError):
            SearchQuery(q=value)


@pytest.mark.asyncio
async def test_search_empty_result_and_transport_failure():
    transport = AsyncMock()
    transport.search.return_value = {"timed_out": False, "_shards": {"total": 1, "successful": 1, "failed": 0},
                                     "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []}}
    result = await SearchClient(transport, "pages").search(SearchQuery(q="none"))
    assert (result.items, result.total) == ([], 0)
    transport.search.side_effect = TimeoutError()
    with pytest.raises(TimeoutError):
        await SearchClient(transport, "pages").search(SearchQuery(q="none"))
