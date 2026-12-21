"""Public API application."""

import hmac
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Annotated
from uuid import UUID

import aiohttp
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.security import APIKeyHeader
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    ValidationError,
    field_validator,
)

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def require_admin(key: Annotated[str | None, Depends(api_key_header)]) -> None:
    expected = os.environ.get("ADMIN_API_KEY", "")
    if not expected.strip():
        raise HTTPException(status_code=503, detail="API configuration unavailable")
    if not key or not hmac.compare_digest(key.encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="Invalid API key")


class CreateCrawlRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    start_urls: list[HttpUrl] = Field(min_length=1)


class CreateCrawlResponse(BaseModel):
    crawl_id: UUID


class CrawlStatusResponse(BaseModel):
    crawl_id: UUID
    state: str
    url_counts: dict[str, int]


class SearchItem(BaseModel):
    page_id: UUID
    crawl_id: UUID
    url: str
    title: str
    score: float = Field(allow_inf_nan=False)
    highlights: list[Annotated[str, Field(max_length=500)]] | None = Field(default=None, max_length=3)


class SearchResponse(BaseModel):
    items: list[SearchItem] = Field(max_length=100)
    total: int = Field(ge=0)
    limit: int = Field(ge=1, le=100)
    offset: int = Field(ge=0)


class KeywordItem(BaseModel):
    term: str = Field(max_length=64)
    score: float = Field(allow_inf_nan=False)


class PageResponse(BaseModel):
    page_id: UUID
    crawl_id: UUID
    url: str
    canonical_url: str | None = Field(max_length=16384)
    title: str
    http_status: int = Field(ge=100, le=599)
    content_type: str
    fetched_at: datetime
    indexed_at: datetime
    keywords: list[KeywordItem]

    @field_validator("fetched_at", "indexed_at")
    @classmethod
    def validate_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("Timestamp must be timezone-aware UTC")
        return value


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
    app.state.http_session = session
    try:
        yield
    finally:
        await session.close()


app = FastAPI(
    title="Web Crawler API",
    description="Public API for crawler control and search.",
    version="0.1.0",
    lifespan=lifespan,
)


@app.get("/health", include_in_schema=False)
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post(
    "/crawls",
    response_model=CreateCrawlResponse,
    status_code=201,
    dependencies=[Depends(require_admin)]
)
async def create_crawl(payload: CreateCrawlRequest, request: Request) -> CreateCrawlResponse:
    base_url = os.environ.get("FRONTIER_INTERNAL_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="API configuration unavailable")
    try:
        async with request.app.state.http_session.post(
            f"{base_url}/internal/crawls",
            json={"seed_urls": [str(url) for url in payload.start_urls]},
            allow_redirects=False,
        ) as response:
            if response.status == 422:
                raise HTTPException(status_code=422, detail="Frontier rejected crawl URLs")
            if response.status != 201:
                raise HTTPException(status_code=502, detail="Frontier unavailable")
            return CreateCrawlResponse.model_validate(await response.json())
    except (aiohttp.ClientError, TimeoutError, ValueError, ValidationError) as error:
        raise HTTPException(status_code=502, detail="Frontier unavailable") from error


@app.get("/crawls/{crawl_id}", response_model=CrawlStatusResponse)
async def get_crawl_status(crawl_id: UUID, request: Request) -> CrawlStatusResponse:
    base_url = os.environ.get("FRONTIER_INTERNAL_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="API configuration unavailable")
    try:
        async with request.app.state.http_session.get(
                f"{base_url}/internal/crawls/{crawl_id}",
                allow_redirects=False
        ) as response:
            if response.status == 404:
                raise HTTPException(status_code=404, detail="Crawl not found")
            if response.status != 200:
                raise HTTPException(status_code=502, detail="Frontier unavailable")
            result = CrawlStatusResponse.model_validate(await response.json())
            if result.crawl_id != crawl_id:
                raise HTTPException(status_code=502, detail="Frontier unavailable")
            return result
    except (aiohttp.ClientError, TimeoutError, ValueError, ValidationError) as error:
        raise HTTPException(status_code=502, detail="Frontier unavailable") from error


@app.get("/search", response_model=SearchResponse)
async def search(
    q: str,
    request: Request,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0, le=9999)] = 0,
) -> SearchResponse:
    q = q.strip()
    if not q or len(q) > 500 or (
            len(q) >= 2 and q.startswith('"') and q.endswith('"') and not q[1:-1].strip()
    ):
        raise HTTPException(status_code=422, detail="Invalid search query")
    if offset + limit > 10000:
        raise HTTPException(status_code=422, detail="Search result window exceeds the maximum")
    base_url = os.environ.get("CONTENT_INTERNAL_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="API configuration unavailable")
    try:
        async with request.app.state.http_session.get(
                f"{base_url}/internal/search",
                params={"q": q, "limit": limit, "offset": offset},
                allow_redirects=False,
        ) as response:
            if response.status != 200:
                raise HTTPException(status_code=502, detail="Content unavailable")
            result = SearchResponse.model_validate(await response.json())
            if (result.offset != offset or result.limit != limit or len(result.items) > limit):
                raise HTTPException(status_code=502, detail="Content unavailable")
            return result
    except (aiohttp.ClientError, TimeoutError, ValueError, ValidationError) as error:
        raise HTTPException(status_code=502, detail="Content unavailable") from error


@app.get("/pages/{page_id}", response_model=PageResponse)
async def page_details(page_id: UUID, request: Request) -> PageResponse:
    base_url = os.environ.get("CONTENT_INTERNAL_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="API configuration unavailable")
    try:
        async with request.app.state.http_session.get(
                f"{base_url}/internal/pages/{page_id}",
                allow_redirects=False
        ) as response:
            if response.status == 404:
                raise HTTPException(status_code=404, detail="Page not found")
            if response.status != 200:
                raise HTTPException(status_code=502, detail="Content unavailable")
            result = PageResponse.model_validate(await response.json())
            if result.page_id != page_id:
                raise HTTPException(status_code=502, detail="Content unavailable")
            return result
    except (aiohttp.ClientError, TimeoutError, ValueError, ValidationError) as error:
        raise HTTPException(status_code=502, detail="Content unavailable") from error
