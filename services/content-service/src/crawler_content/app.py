"""Create Content's internal API with injectable storage adapters."""
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncSession

from crawler_content.api.router import router
from crawler_content.search.client import SearchClient


def create_app(
        *,
        session_factory: Callable[[],
        AbstractAsyncContextManager[AsyncSession]] | None = None,
        search_client: SearchClient | None = None
) -> FastAPI:
    """Build the API; managed resource startup is added in the lifecycle stage."""
    app = FastAPI()
    app.state.session_factory = session_factory
    app.state.search_client = search_client
    app.include_router(router)
    return app
