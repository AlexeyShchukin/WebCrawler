"""Immutable values returned by content extraction."""
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

EVENT_ENVELOPE_RESERVE_BYTES = 8192
LINKS_EVENT_MAX_BYTES = 1048576


@dataclass(frozen=True, slots=True)
class KeywordScore:
    term: str
    score: float


@dataclass(frozen=True, slots=True)
class ExtractionLimits:
    max_title_chars: int = 2048
    max_text_chars: int = 1000000
    max_links: int = 1000
    max_link_payload_bytes: int = LINKS_EVENT_MAX_BYTES

    def __post_init__(self) -> None:
        if min(self.max_title_chars, self.max_text_chars, self.max_links) <= 0:
            raise ValueError("Extraction limits must be positive")
        if self.max_link_payload_bytes <= EVENT_ENVELOPE_RESERVE_BYTES:
            raise ValueError("Link payload limit must reserve space for the event envelope")


@dataclass(frozen=True, slots=True)
class ExtractedPage:
    title: str
    text: str
    canonical_url: str | None
    links: tuple[str, ...]
    title_truncated: bool
    text_truncated: bool
    links_truncated: bool = False


@dataclass(frozen=True, slots=True)
class ProjectionToken:
    page_id: UUID
    fetch_attempt: int
    projection_version: int


@dataclass(frozen=True, slots=True)
class PreparedPage:
    page_id: UUID
    crawl_id: UUID
    url_id: UUID
    fetch_attempt: int
    projection_version: int
    source_event_id: UUID
    url: str
    http_status: int
    content_type: str
    content_ref: str
    fetched_at: datetime
    state: str
    title: str | None
    text: str | None
    canonical_url: str | None
    links: tuple[str, ...]
    keywords: tuple[KeywordScore, ...]
    title_truncated: bool
    text_truncated: bool
    links_truncated: bool
