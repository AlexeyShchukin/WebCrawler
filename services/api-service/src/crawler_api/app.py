"""Public API application."""

import asyncio
import hmac
import json
import os
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Annotated, Literal, Self
from unicodedata import category
from urllib.parse import urlsplit
from uuid import UUID

import aiohttp
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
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
from redis.asyncio import Redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from redis.retry import Retry

from crawler_api.errors import (
    AUTH_RESPONSE,
    COMMON_RESPONSES,
    NOT_FOUND_RESPONSE,
    ErrorResponse,
)
from crawler_api.rate_limit import RedisRateLimiter
from crawler_api.settings import ApiLimits
from crawler_api.upstream import read_json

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


def frontier_headers() -> dict[str, str]:
    secret = os.environ.get("API_INTERNAL_SECRET", "")
    admin_secret = os.environ.get("ADMIN_API_KEY", "")
    if not secret.strip() or (admin_secret.strip() and hmac.compare_digest(secret.encode(), admin_secret.encode())):
        raise HTTPException(status_code=503, detail="API configuration unavailable")
    return {"X-Internal-Secret": secret}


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
                char.isspace() or category(char) == "Cc" or char == "\\" for char in value
            ):
                raise ValueError("Invalid URL")
            try:
                parsed = urlsplit(value)
                if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
                    raise ValueError("Invalid absolute URL")
                AnyHttpUrl(value)
                if parsed.username is not None or parsed.password is not None:
                    raise ValueError("URL userinfo is not allowed")
                _ = parsed.port
            except ValueError as error:
                raise ValueError("Invalid URL") from error
        return urls


class CreateCrawlResponse(BaseModel):
    crawl_id: UUID


class UrlCounts(BaseModel):
    model_config = ConfigDict(extra="forbid")
    queued: Annotated[int, Field(strict=True, ge=0)]
    fetching: Annotated[int, Field(strict=True, ge=0)]
    downloaded: Annotated[int, Field(strict=True, ge=0)]
    fetched: Annotated[int, Field(strict=True, ge=0)]
    failed: Annotated[int, Field(strict=True, ge=0)]
    skipped: Annotated[int, Field(strict=True, ge=0)]


class CrawlStatusResponse(BaseModel):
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


class SearchItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    page_id: UUID
    crawl_id: UUID
    url: str
    title: str
    score: float = Field(strict=True, allow_inf_nan=False)
    highlights: list[Annotated[str, Field(max_length=500)]] | None = Field(default=None, max_length=3)


class SearchQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    q: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)] = Field(
        description="Leading and trailing whitespace is removed. Empty queries and empty quoted phrases are invalid."
    )
    limit: int = Field(default=20, ge=1, le=100)
    offset: int = Field(default=0, ge=0, le=9999, description="The sum offset + limit must not exceed 10000.")
    crawl_id: UUID | None = None

    @model_validator(mode="after")
    def validate_query(self) -> Self:
        if self.offset + self.limit > 10000:
            raise ValueError("Search result window exceeds the maximum")
        if len(self.q) >= 2 and self.q.startswith('"') and self.q.endswith('"') and not self.q[1:-1].strip():
            raise ValueError("Quoted search phrase must not be empty")
        return self


class SearchResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[SearchItem] = Field(max_length=100)
    total: int = Field(strict=True, ge=0)
    limit: int = Field(strict=True, ge=1, le=100)
    offset: int = Field(strict=True, ge=0)


class KeywordItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    term: str = Field(max_length=64)
    score: float = Field(strict=True, allow_inf_nan=False)


class PageResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")
    page_id: UUID
    crawl_id: UUID
    url: str
    canonical_url: str | None = Field(max_length=16384)
    title: str
    http_status: int = Field(strict=True, ge=100, le=599)
    content_type: str
    fetched_at: datetime
    indexed_at: datetime
    keywords: list[KeywordItem]

    @field_validator("fetched_at", "indexed_at", mode="before")
    @classmethod
    def validate_timestamp_format(cls, value: object) -> object:
        if not isinstance(value, str) or not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)", value
        ):
            raise ValueError("Timestamp must be an ISO 8601 UTC string")
        return value

    @field_validator("fetched_at", "indexed_at")
    @classmethod
    def validate_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("Timestamp must be timezone-aware UTC")
        return value


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    app.state.api_limits = ApiLimits.from_environment()
    app.openapi_schema = None
    redis_host = os.environ.get("API_REDIS_HOST", "")
    redis_password = os.environ.get("API_REDIS_PASSWORD", "")
    redis = Redis(host=redis_host, port=int(os.environ.get("API_REDIS_PORT", "6379")),
                  username="api", password=redis_password,
                  socket_connect_timeout=0.2, socket_timeout=0.5,
                  max_connections=32, retry=Retry(NoBackoff(), 0)) if redis_host and redis_password else None
    app.state.rate_limiter = RedisRateLimiter(redis) if redis is not None else None
    session = aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=9.5), auto_decompress=False,
        headers={"Accept-Encoding": "gzip, deflate"},
    )
    app.state.http_session = session
    try:
        yield
    finally:
        await session.close()
        if redis is not None:
            await redis.aclose()


app = FastAPI(
    title="Web Crawler API",
    description="Public API for crawler control and search.",
    version="0.1.0",
    lifespan=lifespan,
)


@app.exception_handler(RequestValidationError)
async def safe_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    return JSONResponse(status_code=422, content={"detail": [{"type": "invalid_request", "msg": "Invalid request"}]})


def reject_nonfinite_constant(value: str) -> None:
    raise ValueError("Invalid JSON constant")


async def read_crawl_request(
    request: Request, _: Annotated[None, Depends(require_admin)]
) -> CreateCrawlRequest:
    limit = request.app.state.api_limits.max_crawl_body_bytes
    body = bytearray()
    if request.headers.get("content-encoding", "identity").lower() != "identity":
        raise HTTPException(status_code=422, detail="Invalid request")
    async for chunk in request.stream():
        if len(body) + len(chunk) > limit:
            raise HTTPException(status_code=413, detail="Request body too large")
        body.extend(chunk)
    try:
        decoded = body.decode("utf-8")
    except UnicodeDecodeError:
        raise HTTPException(status_code=400, detail="Invalid request encoding") from None
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
        raise HTTPException(status_code=422, detail="Invalid request")
    try:
        data = json.loads(decoded, parse_constant=reject_nonfinite_constant)
        limits: ApiLimits = request.app.state.api_limits
        if isinstance(data, dict) and isinstance(data.get("start_urls"), list):
            urls = data["start_urls"]
            if len(urls) > limits.max_start_urls or any(
                isinstance(url, str) and len(url) > limits.max_url_length for url in urls
            ):
                raise HTTPException(status_code=422, detail="Crawl request exceeds configured limits")
        return CreateCrawlRequest.model_validate(data)
    except (ValueError, RecursionError):
        raise HTTPException(status_code=422, detail="Invalid request") from None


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
    try:
        async with asyncio.timeout(0.5):
            retry = await limiter.check(request.client.host if request.client else "unknown", bucket, limit)
    except (RedisError, TimeoutError, ValueError):
        return JSONResponse(status_code=503, content={"detail": "Rate limiter unavailable"})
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
    responses={**COMMON_RESPONSES, **AUTH_RESPONSE,
               400: {"model": ErrorResponse, "description": "Invalid UTF-8"},
               413: {"model": ErrorResponse, "description": "Request body too large"}},
    openapi_extra={"requestBody": {"required": True, "description": "Maximum body size: 5 MiB by default.",
                                   "content": {"application/json": {
        "schema": {"$ref": "#/components/schemas/CreateCrawlRequest"}
    }}}},
)
async def create_crawl(payload: Annotated[CreateCrawlRequest, Depends(read_crawl_request)], request: Request) -> CreateCrawlResponse:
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
            headers=frontier_headers(),
            allow_redirects=False,
        ) as response:
            if response.status == 422:
                raise HTTPException(status_code=422, detail="Frontier rejected crawl URLs")
            if response.status == 503:
                raise HTTPException(status_code=503, detail="Frontier unavailable")
            if response.status != 201:
                raise HTTPException(status_code=502, detail="Frontier unavailable")
            return CreateCrawlResponse.model_validate(
                await read_json(response, max_bytes=request.app.state.api_limits.frontier_create_max_response_bytes)
            )
    except TimeoutError as error:
        raise HTTPException(status_code=504, detail="Frontier unavailable") from error
    except (aiohttp.ClientError, ValueError, ValidationError, RecursionError) as error:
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
                headers=frontier_headers(),
                allow_redirects=False
        ) as response:
            if response.status == 404:
                raise HTTPException(status_code=404, detail="Crawl not found")
            if response.status == 503:
                raise HTTPException(status_code=503, detail="Frontier unavailable")
            if response.status != 200:
                raise HTTPException(status_code=502, detail="Frontier unavailable")
            result = CrawlStatusResponse.model_validate(
                await read_json(response, max_bytes=request.app.state.api_limits.frontier_status_max_response_bytes)
            )
            if result.crawl_id != crawl_id:
                raise HTTPException(status_code=502, detail="Frontier unavailable")
            return result
    except TimeoutError as error:
        raise HTTPException(status_code=504, detail="Frontier unavailable") from error
    except (aiohttp.ClientError, ValueError, ValidationError, RecursionError) as error:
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
            result = SearchResponse.model_validate(
                await read_json(response, max_bytes=request.app.state.api_limits.content_search_max_response_bytes)
            )
            expected_count = min(query.limit, max(0, result.total - query.offset))
            if (result.offset != query.offset or result.limit != query.limit
                    or len(result.items) != expected_count
                    or (query.crawl_id is not None
                        and any(item.crawl_id != query.crawl_id for item in result.items))):
                raise HTTPException(status_code=502, detail="Content unavailable")
            return result
    except TimeoutError as error:
        raise HTTPException(status_code=504, detail="Content unavailable") from error
    except (aiohttp.ClientError, ValueError, ValidationError, RecursionError) as error:
        raise HTTPException(status_code=502, detail="Content unavailable") from error


_default_openapi = app.openapi


def configured_openapi() -> dict:
    schema = _default_openapi()
    limits = getattr(app.state, "api_limits", None) or ApiLimits()
    request_schema = CreateCrawlRequest.model_json_schema()
    urls = request_schema["properties"]["start_urls"]
    urls["maxItems"] = limits.max_start_urls
    urls["items"]["maxLength"] = limits.max_url_length
    urls["description"] = "Seed URLs; count and per-URL length limits reflect the current configuration."
    schema.setdefault("components", {}).setdefault("schemas", {})["CreateCrawlRequest"] = request_schema
    body = schema["paths"]["/crawls"]["post"]["requestBody"]
    body["description"] = f"Maximum request body size: {limits.max_crawl_body_bytes} bytes."
    return schema


app.openapi = configured_openapi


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
            result = PageResponse.model_validate(
                await read_json(response, max_bytes=request.app.state.api_limits.content_page_max_response_bytes)
            )
            if result.page_id != page_id:
                raise HTTPException(status_code=502, detail="Content unavailable")
            return result
    except TimeoutError as error:
        raise HTTPException(status_code=504, detail="Content unavailable") from error
    except (aiohttp.ClientError, ValueError, ValidationError, RecursionError) as error:
        raise HTTPException(status_code=502, detail="Content unavailable") from error
