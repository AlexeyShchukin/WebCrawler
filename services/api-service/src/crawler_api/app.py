"""Public API application."""

import hmac
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Annotated, Self
from urllib.parse import urlsplit
from uuid import UUID

import aiohttp
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from fastapi.security import APIKeyHeader
from pydantic import (
    AnyHttpUrl,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    field_validator,
    model_validator,
)

from crawler_api.errors import AUTH_RESPONSE, COMMON_RESPONSES, NOT_FOUND_RESPONSE
from crawler_api.rate_limit import RateLimiter
from crawler_api.settings import ApiLimits

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def require_admin(key: Annotated[str | None, Depends(api_key_header)]) -> None:
    expected = os.environ.get("ADMIN_API_KEY", "")
    if not expected.strip():
        raise HTTPException(status_code=503, detail="API configuration unavailable")
    if not key or not hmac.compare_digest(key.encode(), expected.encode()):
        raise HTTPException(
            status_code=401,
            detail="Invalid API key",
            headers={"WWW-Authenticate": 'ApiKey realm="crawler"'},
        )


class CreateCrawlRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    start_urls: list[str] = Field(
        min_length=1,
        description="Seed URLs. The configured count and URL length limits default to 100 and 4096.",
    )

    @field_validator("start_urls")
    @classmethod
    def validate_start_urls(cls, urls: list[str]) -> list[str]:
        for value in urls:
            if not value or len(value) > 16384 or any(
                char.isspace() or ord(char) < 32 or char == "\\" for char in value
            ):
                raise ValueError("Invalid URL")
            try:
                parsed = urlsplit(value)
                AnyHttpUrl(value)
                if parsed.username is not None or parsed.password is not None:
                    raise ValueError("URL userinfo is not allowed")
                _ = parsed.port
            except ValueError as error:
                raise ValueError("Invalid URL") from error
        return urls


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


class SearchQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    q: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]
    limit: int = Field(default=20, ge=1, le=100)
    offset: int = Field(default=0, ge=0, le=9999)
    crawl_id: UUID | None = None

    @model_validator(mode="after")
    def validate_query(self) -> Self:
        if self.offset + self.limit > 10000:
            raise ValueError("Search result window exceeds the maximum")
        if len(self.q) >= 2 and self.q.startswith('"') and self.q.endswith('"') and not self.q[1:-1].strip():
            raise ValueError("Quoted search phrase must not be empty")
        return self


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
    app.state.api_limits = ApiLimits.from_environment()
    app.state.rate_limiter = RateLimiter()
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


@app.middleware("http")
async def limit_requests(request: Request, call_next):
    method, path = request.method, request.url.path
    limits = getattr(request.app.state, "api_limits", None)
    limiter = getattr(request.app.state, "rate_limiter", None)
    if method == "POST" and path == "/crawls":
        bucket, limit = "create", limits.rate_create_per_minute if limits else None
    elif method == "GET" and path == "/search":
        bucket, limit = "search", limits.rate_search_per_minute if limits else None
    elif method == "GET" and path.startswith(("/crawls/", "/pages/")):
        bucket, limit = "read", limits.rate_read_per_minute if limits else None
    else:
        return await call_next(request)
    if limiter is None or limit is None:
        return JSONResponse(status_code=503, content={"detail": "API configuration unavailable"})
    retry = limiter.check(request.client.host if request.client else "unknown", bucket, limit)
    if retry is not None:
        return JSONResponse(status_code=429, content={"detail": "Rate limit exceeded"},
                            headers={"Retry-After": str(retry)})
    return await call_next(request)


@app.get("/health", include_in_schema=False)
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post(
    "/crawls",
    response_model=CreateCrawlResponse,
    status_code=201,
    dependencies=[Depends(require_admin)],
    responses={**COMMON_RESPONSES, **AUTH_RESPONSE},
)
async def create_crawl(payload: CreateCrawlRequest, request: Request) -> CreateCrawlResponse:
    limits: ApiLimits = request.app.state.api_limits
    if len(payload.start_urls) > limits.max_start_urls or any(
        len(url) > limits.max_url_length for url in payload.start_urls
    ):
        raise HTTPException(status_code=422, detail="Crawl request exceeds configured limits")
    base_url = os.environ.get("FRONTIER_INTERNAL_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="API configuration unavailable")
    try:
        async with request.app.state.http_session.post(
            f"{base_url}/internal/crawls",
            json={"seed_urls": payload.start_urls},
            allow_redirects=False,
        ) as response:
            if response.status == 422:
                raise HTTPException(status_code=422, detail="Frontier rejected crawl URLs")
            if response.status == 503:
                raise HTTPException(status_code=503, detail="Frontier unavailable")
            if response.status != 201:
                raise HTTPException(status_code=502, detail="Frontier unavailable")
            return CreateCrawlResponse.model_validate(await response.json())
    except TimeoutError as error:
        raise HTTPException(status_code=504, detail="Frontier unavailable") from error
    except (aiohttp.ClientError, ValueError, ValidationError) as error:
        raise HTTPException(status_code=502, detail="Frontier unavailable") from error


@app.get("/crawls/{crawl_id}", response_model=CrawlStatusResponse,
         responses={**COMMON_RESPONSES, **NOT_FOUND_RESPONSE})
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
            if response.status == 503:
                raise HTTPException(status_code=503, detail="Frontier unavailable")
            if response.status != 200:
                raise HTTPException(status_code=502, detail="Frontier unavailable")
            result = CrawlStatusResponse.model_validate(await response.json())
            if result.crawl_id != crawl_id:
                raise HTTPException(status_code=502, detail="Frontier unavailable")
            return result
    except TimeoutError as error:
        raise HTTPException(status_code=504, detail="Frontier unavailable") from error
    except (aiohttp.ClientError, ValueError, ValidationError) as error:
        raise HTTPException(status_code=502, detail="Frontier unavailable") from error


@app.get("/search", response_model=SearchResponse, responses=COMMON_RESPONSES)
async def search(
    query: Annotated[SearchQuery, Query()],
    request: Request,
) -> SearchResponse:
    base_url = os.environ.get("CONTENT_INTERNAL_URL", "").rstrip("/")
    if not base_url:
        raise HTTPException(status_code=503, detail="API configuration unavailable")
    try:
        params = query.model_dump(mode="json", exclude_none=True)
        async with request.app.state.http_session.get(
                f"{base_url}/internal/search",
                params=params,
                allow_redirects=False,
        ) as response:
            if response.status == 503:
                raise HTTPException(status_code=503, detail="Content unavailable")
            if response.status != 200:
                raise HTTPException(status_code=502, detail="Content unavailable")
            result = SearchResponse.model_validate(await response.json())
            expected_count = min(query.limit, max(0, result.total - query.offset))
            if (result.offset != query.offset or result.limit != query.limit
                    or len(result.items) != expected_count
                    or (query.crawl_id is not None
                        and any(item.crawl_id != query.crawl_id for item in result.items))):
                raise HTTPException(status_code=502, detail="Content unavailable")
            return result
    except TimeoutError as error:
        raise HTTPException(status_code=504, detail="Content unavailable") from error
    except (aiohttp.ClientError, ValueError, ValidationError) as error:
        raise HTTPException(status_code=502, detail="Content unavailable") from error


@app.get("/pages/{page_id}", response_model=PageResponse,
         responses={**COMMON_RESPONSES, **NOT_FOUND_RESPONSE})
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
            if response.status == 503:
                raise HTTPException(status_code=503, detail="Content unavailable")
            if response.status != 200:
                raise HTTPException(status_code=502, detail="Content unavailable")
            result = PageResponse.model_validate(await response.json())
            if result.page_id != page_id:
                raise HTTPException(status_code=502, detail="Content unavailable")
            return result
    except TimeoutError as error:
        raise HTTPException(status_code=504, detail="Content unavailable") from error
    except (aiohttp.ClientError, ValueError, ValidationError) as error:
        raise HTTPException(status_code=502, detail="Content unavailable") from error
