"""Content's internal search and page-detail endpoints."""
from collections.abc import AsyncIterator
from typing import Annotated
from uuid import UUID

from elastic_transport import TransportError
from elasticsearch import ApiError
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from crawler_content.application.queries import ContentQueries
from crawler_content.schemas import PageResponse, SearchQuery, SearchResponse
from crawler_content.search.client import (
    IncompleteSearchError,
    InvalidSearchDocumentError,
)

router = APIRouter()


async def content_session(request: Request) -> AsyncIterator[AsyncSession]:
    factory = getattr(request.app.state, "session_factory", None)
    if factory is None:
        raise HTTPException(status_code=503, detail="Page storage unavailable")
    try:
        async with factory() as session:
            yield session
    except (SQLAlchemyError, OSError, TimeoutError) as error:
        raise HTTPException(status_code=503, detail="Page storage unavailable") from error


@router.get("/internal/pages/{page_id}", response_model=PageResponse)
async def page_details(page_id: UUID, session: Annotated[AsyncSession, Depends(content_session)]) -> PageResponse:
    page = await ContentQueries(session).get_page(page_id)
    if page is None:
        raise HTTPException(status_code=404, detail="Page not found")
    return page


@router.get("/internal/search", response_model=SearchResponse)
async def search_pages(query: Annotated[SearchQuery, Query()], request: Request) -> SearchResponse:
    search = getattr(request.app.state, "search_client", None)
    if search is None:
        raise HTTPException(status_code=503, detail="Search unavailable")
    try:
        return await search.search(query)
    except InvalidSearchDocumentError as error:
        raise HTTPException(status_code=500, detail="Search unavailable") from error
    except ApiError as error:
        status = 503 if error.status_code in {404, 408, 429, 500, 502, 503, 504} else 500
        raise HTTPException(status_code=status, detail="Search unavailable") from error
    except (IncompleteSearchError, TransportError, OSError, TimeoutError) as error:
        raise HTTPException(status_code=503, detail="Search unavailable") from error
