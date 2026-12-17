"""Validation of Content-owned search and page response contracts."""
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from pydantic import ValidationError

from crawler_content.schemas import (
    KeywordItem,
    PageResponse,
    SearchItem,
    SearchQuery,
    SearchResponse,
)


def test_search_query_defaults_trim_and_uuid():
    crawl_id = uuid4()
    query = SearchQuery(q="  unicode search  ", crawl_id=str(crawl_id))
    assert (query.q, query.limit, query.offset, query.crawl_id) == ("unicode search", 20, 0, crawl_id)
    assert SearchQuery(q="x", limit=100, offset=9900).offset == 9900
    assert SearchQuery(q="x" * 500).q == "x" * 500


@pytest.mark.parametrize("kwargs", [
    {"q": ""}, {"q": "  \t "}, {"q": "x" * 501}, {"q": "x", "limit": 0},
    {"q": "x", "limit": 101}, {"q": "x", "offset": -1}, {"q": "x", "offset": 9981},
    {"q": "x", "crawl_id": "not-a-uuid"}, {"q": "x", "dsl": {}},
])
def test_search_query_rejects_invalid_bounds_and_extra_fields(kwargs):
    with pytest.raises(ValidationError):
        SearchQuery(**kwargs)


def test_search_response_contract_and_bounded_highlights():
    item = SearchItem(page_id=uuid4(), crawl_id=uuid4(), url="https://example.test/", title="Title", score=1.25,
                      highlights=["safe fragment"])
    response = SearchResponse(items=[item], total=1, limit=20, offset=0)
    assert response.model_dump(mode="json")["items"][0]["highlights"] == ["safe fragment"]
    with pytest.raises(ValidationError):
        SearchItem(**{**item.model_dump(), "highlights": ["x"] * 4})
    with pytest.raises(ValidationError):
        SearchItem(**{**item.model_dump(), "highlights": ["x" * 501]})
    with pytest.raises(ValidationError):
        SearchResponse(items=[item] * 101, total=101, limit=100, offset=0)


def test_page_response_exposes_only_metadata_and_ordered_keywords():
    first = KeywordItem(term="alpha", score=0.75)
    second = KeywordItem(term="beta", score=0.25)
    data = {"page_id": uuid4(), "crawl_id": uuid4(), "url": "https://example.test/", "canonical_url": None,
            "title": "Title", "http_status": 200, "content_type": "text/html", "fetched_at": datetime.now(UTC),
            "indexed_at": datetime.now(UTC), "keywords": [first, second]}
    response = PageResponse(**data)
    assert [item.term for item in response.keywords] == ["alpha", "beta"]
    assert not {"content_ref", "text", "error_detail", "html"} & response.model_dump().keys()
    with pytest.raises(ValidationError):
        PageResponse(**data, content_ref="secret")


def test_scores_must_be_finite():
    with pytest.raises(ValidationError):
        KeywordItem(term="term", score=float("nan"))
    with pytest.raises(ValidationError):
        SearchItem(page_id=uuid4(), crawl_id=uuid4(), url="https://example.test/", title="", score=float("inf"))


def page_payload(**overrides):
    return {"page_id": uuid4(), "crawl_id": uuid4(), "url": "https://example.test/",
            "canonical_url": None, "title": "Title", "http_status": 200, "content_type": "text/html",
            "fetched_at": datetime.now(UTC), "indexed_at": datetime.now(UTC), "keywords": [], **overrides}


def test_keyword_term_and_canonical_url_lengths_use_existing_limits():
    assert len(KeywordItem(term="a" * 64, score=1).term) == 64
    with pytest.raises(ValidationError):
        KeywordItem(term="a" * 65, score=1)
    assert len(PageResponse(**page_payload(canonical_url="a" * 16384)).canonical_url) == 16384
    with pytest.raises(ValidationError):
        PageResponse(**page_payload(canonical_url="a" * 16385))
    assert PageResponse(**page_payload(canonical_url=None)).canonical_url is None


def test_response_keeps_unrestricted_url_title_and_keyword_count():
    payload = page_payload(url="x" * 20000, title="t" * 3000,
                           keywords=[KeywordItem(term="word", score=1)] * 101)
    response = PageResponse(**payload)
    assert len(response.url) == 20000 and len(response.title) == 3000 and len(response.keywords) == 101


def test_search_response_items_cannot_exceed_limit():
    item = SearchItem(page_id=uuid4(), crawl_id=uuid4(), url="url", title="title", score=1)
    assert len(SearchResponse(items=[item] * 2, total=2, limit=2, offset=0).items) == 2
    with pytest.raises(ValidationError):
        SearchResponse(items=[item] * 3, total=3, limit=2, offset=0)


@pytest.mark.parametrize("field", ["fetched_at", "indexed_at"])
@pytest.mark.parametrize("timestamp", ["2026-01-01T12:00:00", "2026-01-01T12:00:00+01:00",
                                       "2026-01-01T12:00:00+02:00"])
def test_page_timestamps_reject_naive_or_non_utc(field, timestamp):
    with pytest.raises(ValidationError):
        PageResponse(**page_payload(**{field: timestamp}))


def test_page_timestamps_accept_utc_aware_values():
    response = PageResponse(**page_payload(fetched_at="2026-01-01T12:00:00Z",
                                           indexed_at="2026-01-01T12:00:01+00:00"))
    assert response.fetched_at.utcoffset().total_seconds() == 0
    assert response.indexed_at.utcoffset().total_seconds() == 0


def test_search_response_result_window_is_bounded():
    assert SearchResponse(items=[], total=0, limit=100, offset=9900).offset == 9900
    with pytest.raises(ValidationError):
        SearchResponse(items=[], total=0, limit=100, offset=9901)
