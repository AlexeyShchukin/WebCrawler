"""Word and phrase search against an isolated Elasticsearch index."""
from uuid import UUID, uuid4

import pytest

from crawler_content.schemas import SearchQuery
from crawler_content.search.client import SearchClient

from . import test_search_client

isolated_search_index = test_search_client.isolated_search_index
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_search_words_phrases_filter_and_keyword(isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    first_crawl, other_crawl = uuid4(), uuid4()
    docs = [
        (UUID(int=1), first_crawl, "ordinary", "alpha beta", ["specialterm"]),
        (UUID(int=2), first_crawl, "ordinary", "beta alpha", []),
        (UUID(int=3), other_crawl, "ordinary", "alpha beta", []),
    ]
    for page_id, crawl_id, title, text, keywords in docs:
        await search.index_document(page_id, 1, {"page_id": str(page_id), "crawl_id": str(crawl_id),
                                                 "url": "https://example.test/", "title": title,
                                                 "text": text, "keywords": keywords})
    await client.indices.refresh(index=index)
    words = await search.search(SearchQuery(q="alpha beta", crawl_id=first_crawl))
    phrase = await search.search(SearchQuery(q='"alpha beta"', crawl_id=first_crawl))
    keyword = await search.search(SearchQuery(q="specialterm"))
    assert {item.page_id for item in words.items} == {UUID(int=1), UUID(int=2)}
    assert [item.page_id for item in phrase.items] == [UUID(int=1)]
    assert [item.page_id for item in keyword.items] == [UUID(int=1)]
    assert words.total == 2 and phrase.total == 1
    assert any("<em>alpha</em>" in fragment for fragment in words.items[0].highlights)
    assert any("<em>alpha beta</em>" in fragment for fragment in phrase.items[0].highlights)
    assert keyword.items[0].highlights is None
    assert (await search.search(SearchQuery(q="unmatched"))).items == []


async def test_search_boost_pagination_and_untrusted_title(isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    crawl_id = uuid4()
    docs = [
        (UUID(int=1), "ordinary", "boostword", []),
        (UUID(int=2), "boostword", "ordinary", []),
        (UUID(int=3), "same", "same tiequery", []),
        (UUID(int=4), "same", "same tiequery", []),
        (UUID(int=5), "<script>alert(1)</script>", "dangerquery", []),
    ]
    for page_id, title, text, keywords in docs:
        await search.index_document(page_id, 1, {"page_id": str(page_id), "crawl_id": str(crawl_id),
                                                 "url": "https://example.test/", "title": title,
                                                 "text": text, "keywords": keywords})
    await client.indices.refresh(index=index)
    boosted = await search.search(SearchQuery(q="boostword"))
    assert boosted.items[0].page_id == UUID(int=2)
    first = await search.search(SearchQuery(q="tiequery", limit=1, offset=0))
    second = await search.search(SearchQuery(q="tiequery", limit=1, offset=1))
    assert first.items[0].page_id == UUID(int=3)
    assert second.items[0].page_id == UUID(int=4)
    result = await search.search(SearchQuery(q="dangerquery"))
    assert result.items[0].title == "<script>alert(1)</script>"
    assert result.items[0].highlights == ["<em>dangerquery</em>"]


async def test_highlight_escapes_untrusted_html(isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    page_id, crawl_id = uuid4(), uuid4()
    await search.index_document(page_id, 1, {
        "page_id": str(page_id), "crawl_id": str(crawl_id), "url": "https://example.test/",
        "title": "<script>alert(1)</script> highlightword", "text": "highlightword content", "keywords": [],
    })
    await client.indices.refresh(index=index)
    result = await search.search(SearchQuery(q="highlightword"))
    highlights = result.items[0].highlights
    assert highlights and len(highlights) <= 3
    assert all(len(fragment) <= 500 for fragment in highlights)
    assert any("<em>highlightword</em>" in fragment for fragment in highlights)
    assert all("<script>" not in fragment for fragment in highlights)
    assert any("&lt;script&gt;" in fragment for fragment in highlights)


async def test_long_document_remains_searchable_beyond_highlight_limit(isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    crawl_id = uuid4()
    early_id, late_id = uuid4(), uuid4()
    for page_id, content in (
        (early_id, "needlemarker short unicode текст"),
        (late_id, "prefix " * 150000 + " needlemarker"),
    ):
        await search.index_document(page_id, 1, {
            "page_id": str(page_id), "crawl_id": str(crawl_id),
            "url": "https://example.test/", "title": "ordinary", "text": content, "keywords": [],
        })
    await client.indices.refresh(index=index)
    result = await search.search(SearchQuery(q="needlemarker", crawl_id=crawl_id))
    items = {item.page_id: item for item in result.items}
    assert result.total == 2
    assert set(items) == {early_id, late_id}
    assert items[early_id].highlights and any(
        "<em>needlemarker</em>" in fragment for fragment in items[early_id].highlights
    )
    assert items[late_id].highlights is None


async def test_index_highlight_limit_must_cover_query_limit(isolated_search_index):
    from crawler_content.search.client import IncompatibleMappingError

    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    await client.indices.put_settings(index=index, settings={"index.highlight.max_analyzed_offset": 999999})
    with pytest.raises(IncompatibleMappingError, match="highlight limit"):
        await search.validate_mapping()
