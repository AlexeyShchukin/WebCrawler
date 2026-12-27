"""Pydantic request and response models for Frontier's internal API."""

from datetime import datetime
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator


class CreateCrawlRequest(BaseModel):
    """Input for Frontier's internal crawl-creation API."""

    model_config = ConfigDict(extra="forbid")

    seed_urls: list[str] = Field(min_length=1)
    additional_allowed_hosts: list[str] = Field(default_factory=list)


class CreatedCrawlResponse(BaseModel):
    """Response returned after Frontier has durably created a crawl."""

    crawl_id: UUID


class FetchLeaseRequest(BaseModel):
    """Input required to claim a lease for a scheduled fetch."""

    model_config = ConfigDict(extra="forbid")

    crawl_id: UUID
    url_id: UUID
    fetch_attempt: int = Field(ge=1)
    owner_token: UUID


class FetchLeaseResponse(BaseModel):
    """A granted or renewed fetch lease."""

    owner_token: UUID
    lease_until: datetime


class FetchLeaseRenewRequest(FetchLeaseRequest):
    """Input required to renew an existing fetch lease."""


class FetchLeaseSubmitRequest(FetchLeaseRenewRequest):
    """Input required to submit an outcome for a fetch lease."""

    event: dict[str, object]


class UrlCounts(BaseModel):
    """Counts for every persisted URL state."""

    model_config = ConfigDict(extra="forbid")
    queued: Annotated[int, Field(strict=True, ge=0)]
    fetching: Annotated[int, Field(strict=True, ge=0)]
    downloaded: Annotated[int, Field(strict=True, ge=0)]
    fetched: Annotated[int, Field(strict=True, ge=0)]
    failed: Annotated[int, Field(strict=True, ge=0)]
    skipped: Annotated[int, Field(strict=True, ge=0)]


class CrawlStatusResponse(BaseModel):
    """The derived Frontier status exposed to the API service."""

    model_config = ConfigDict(extra="forbid")
    crawl_id: UUID
    state: Literal["running", "completed"]
    url_counts: UrlCounts

    @model_validator(mode="after")
    def validate_state(self) -> Self:
        active = self.url_counts.queued + self.url_counts.fetching + self.url_counts.downloaded
        if (self.state == "running") != (active > 0):
            raise ValueError("Crawl state does not match active URL counts")
        return self
