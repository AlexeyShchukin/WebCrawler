"""Bounded request and response models for Content's internal HTTP API."""
from datetime import datetime, timedelta
from typing import Annotated, Self
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

_QUERY_MAX_LENGTH = 500
_SEARCH_MAX_LIMIT = 100
_SEARCH_MAX_WINDOW = 10000
_HIGHLIGHT_MAX_FRAGMENTS = 3
_HIGHLIGHT_MAX_CHARS = 500
_KEYWORD_MAX_CHARS = 64
_CANONICAL_URL_MAX_CHARS = 16384


class ContentDTO(BaseModel):
    """Reject unrecognized fields in Content-owned contracts."""

    model_config = ConfigDict(extra="forbid")


class SearchQuery(ContentDTO):
    """Validated bounded search parameters."""

    q: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=_QUERY_MAX_LENGTH)]
    limit: int = Field(default=20, ge=1, le=_SEARCH_MAX_LIMIT)
    offset: int = Field(default=0, ge=0)
    crawl_id: UUID | None = None

    @model_validator(mode="after")
    def validate_window(self) -> Self:
        if self.offset + self.limit > _SEARCH_MAX_WINDOW:
            raise ValueError("Search result window exceeds the maximum")
        if len(self.q) >= 2 and self.q.startswith('"') and self.q.endswith('"') and not self.q[1:-1].strip():
            raise ValueError("Quoted search phrase must not be empty")
        return self


class SearchItem(ContentDTO):
    page_id: UUID
    crawl_id: UUID
    url: str
    title: str
    score: float = Field(allow_inf_nan=False)
    highlights: list[Annotated[str, Field(max_length=_HIGHLIGHT_MAX_CHARS)]] | None = Field(
        default=None, max_length=_HIGHLIGHT_MAX_FRAGMENTS,
    )


class SearchResponse(ContentDTO):
    items: list[SearchItem] = Field(max_length=_SEARCH_MAX_LIMIT)
    total: int = Field(ge=0)
    limit: int = Field(ge=1, le=_SEARCH_MAX_LIMIT)
    offset: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_item_count(self) -> Self:
        if self.offset + self.limit > _SEARCH_MAX_WINDOW:
            raise ValueError("Search result window exceeds the maximum")
        if len(self.items) > self.limit:
            raise ValueError("Search results exceed the requested limit")
        return self


class KeywordItem(ContentDTO):
    term: str = Field(max_length=_KEYWORD_MAX_CHARS)
    score: float = Field(allow_inf_nan=False)


class PageResponse(ContentDTO):
    page_id: UUID
    crawl_id: UUID
    url: str
    canonical_url: str | None = Field(max_length=_CANONICAL_URL_MAX_CHARS)
    title: str
    http_status: int = Field(ge=100, le=599)
    content_type: str
    fetched_at: datetime
    indexed_at: datetime
    keywords: list[KeywordItem]

    @field_validator("fetched_at", "indexed_at")
    @classmethod
    def validate_utc_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("Timestamp must be timezone-aware UTC")
        return value
