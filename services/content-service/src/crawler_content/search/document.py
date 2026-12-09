"""Build the canonical Content search projection."""

from collections.abc import Iterable
from typing import TypedDict
from uuid import UUID


class SearchDocument(TypedDict):
    page_id: str
    crawl_id: str
    url: str
    title: str | None
    text: str | None
    keywords: list[str]


def build_search_document(
    page_id: UUID, crawl_id: UUID, url: str, title: str | None, text: str | None,
    keywords: Iterable[str],
) -> SearchDocument:
    """Preserve authoritative values and the caller's keyword order."""
    return {"page_id": str(page_id), "crawl_id": str(crawl_id), "url": url,
            "title": title, "text": text, "keywords": list(keywords)}
