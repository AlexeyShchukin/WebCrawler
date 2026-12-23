"""Validated limits for incoming crawl requests."""

import os

from pydantic import BaseModel, Field, ValidationError


class ApiLimits(BaseModel):
    max_start_urls: int = Field(default=100, ge=1, le=1_000_000)
    max_url_length: int = Field(default=4096, ge=1, le=16384)
    rate_create_per_minute: int = Field(default=10, ge=1, le=1_000_000)
    rate_search_per_minute: int = Field(default=60, ge=1, le=1_000_000)
    rate_read_per_minute: int = Field(default=120, ge=1, le=1_000_000)

    @classmethod
    def from_environment(cls) -> "ApiLimits":
        try:
            return cls(
                max_start_urls=os.environ.get("API_MAX_START_URLS", "100"),
                max_url_length=os.environ.get("MAX_URL_LENGTH", "4096"),
                rate_create_per_minute=os.environ.get("API_RATE_CREATE_PER_MINUTE", "10"),
                rate_search_per_minute=os.environ.get("API_RATE_SEARCH_PER_MINUTE", "60"),
                rate_read_per_minute=os.environ.get("API_RATE_READ_PER_MINUTE", "120"),
            )
        except ValidationError:
            raise RuntimeError("Invalid API limit configuration") from None
