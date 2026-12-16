"""Content internal API and managed process lifecycle."""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from crawler_content.api.router import router
from crawler_content.application.persistence import ContentPersistence
from crawler_content.application.processing import ContentProcessor
from crawler_content.database import (
    create_engine,
    create_session_factory,
    database_healthcheck,
)
from crawler_content.domain.isolated_extraction import extract_isolated
from crawler_content.domain.types import ExtractionLimits
from crawler_content.messaging.outbox import OutboxPublisher
from crawler_content.messaging.subscriptions import (
    INPUT_QUEUE,
    ConsumerSubscriptions,
    open_subscription,
)
from crawler_content.search.client import SearchClient, open_search_client
from crawler_content.search.projection import SearchProjection
from crawler_content.settings import ManagedContentSettings
from crawler_content.storage import ObjectStorage

logger = logging.getLogger(__name__)
_PROBE_TIMEOUT_SECONDS = 3.0
_DRAIN_TIMEOUT_SECONDS = 10.0
_CANCEL_TIMEOUT_SECONDS = 2.0
_CLEANUP_TIMEOUT_SECONDS = 5.0


def _observe_task(task: asyncio.Task) -> None:
    if not task.cancelled():
        error = task.exception()
        if error is not None:
            logger.error("Content background task failed (%s)", type(error).__name__)


async def _bounded_call(operation: Awaitable, timeout: float):
    task = asyncio.ensure_future(operation)
    try:
        done, _ = await asyncio.wait({task}, timeout=timeout)
    except BaseException:
        task.cancel()
        task.add_done_callback(_observe_task)
        raise
    if not done:
        task.cancel()
        task.add_done_callback(_observe_task)
        raise TimeoutError("Content operation timed out")
    return task.result()


async def _close_resource(operation: Awaitable) -> None:
    try:
        await _bounded_call(operation, _CLEANUP_TIMEOUT_SECONDS)
    except TimeoutError:
        logger.warning("Content resource cleanup timed out")


@asynccontextmanager
async def _bounded_resource(context):
    resource = await context.__aenter__()
    try:
        yield resource
    finally:
        await _close_resource(context.__aexit__(None, None, None))


async def _bounded_shutdown(tasks: set[asyncio.Task], timeout: float) -> None:
    if not tasks:
        return
    done, pending = await asyncio.wait(tasks, timeout=timeout)
    for task in pending:
        task.cancel()
    if pending:
        completed, pending = await asyncio.wait(pending, timeout=_CANCEL_TIMEOUT_SECONDS)
        done.update(completed)
    if done:
        await asyncio.gather(*done, return_exceptions=True)
    if pending:
        logger.warning("Shutdown left %d cancellation-resistant tasks", len(pending))
        for task in pending:
            task.add_done_callback(_observe_task)


@asynccontextmanager
async def _managed_lifespan(app: FastAPI) -> AsyncIterator[None]:
    try:
        settings = app.state.managed_settings or ManagedContentSettings()
    except ValidationError as error:
        fields = sorted({str(item["loc"][0]) for item in error.errors() if item["loc"]})
        allowed = ManagedContentSettings.model_fields
        safe_fields = [field for field in fields if field in allowed]
        suffix = ", ".join(safe_fields) if safe_fields else "configuration"
        raise RuntimeError(f"Invalid Content settings: {suffix}") from None
    app.state.managed_settings = settings
    app.state.ready = False
    stack = AsyncExitStack()
    stop = asyncio.Event()
    inflight: set[asyncio.Task] = set()
    tasks: set[asyncio.Task] = set()
    subscription = None
    try:
        engine = create_engine(settings)
        stack.push_async_callback(lambda: _close_resource(engine.dispose()))
        sessions = create_session_factory(engine)
        await _bounded_call(database_healthcheck(engine), _PROBE_TIMEOUT_SECONDS)
        storage = await stack.enter_async_context(_bounded_resource(ObjectStorage(settings)))
        await _bounded_call(storage.healthcheck(), _PROBE_TIMEOUT_SECONDS)
        # ManagedContentSettings forces read-only name/UUID validation here,
        # before connecting a consumer or starting the publisher.
        search = await stack.enter_async_context(_bounded_resource(open_search_client(settings)))
        limits = ExtractionLimits(
            max_title_chars=settings.content_max_title_chars,
            max_text_chars=settings.content_max_text_chars,
            max_links=settings.content_max_links
        )

        async def extract(body: bytes, content_type: str, url: str):
            return await extract_isolated(body, url, content_type, limits)

        persistence = ContentPersistence(sessions)
        processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search),
                                     extract, settings.content_max_keywords)
        subscription = await stack.enter_async_context(_bounded_resource(open_subscription(
            settings.rabbitmq_url,
            processor,
            prefetch_count=settings.content_prefetch_count,
            concurrency=settings.content_concurrency,
            inflight=inflight,
            require_topic=True,
        )))
        if subscription.topic is None:
            raise RuntimeError("Content publisher exchange unavailable")
        publisher = OutboxPublisher(sessions, {"crawler.topic": subscription.topic})
        monitor = ConsumerSubscriptions(subscription.channel, subscription.consumer_tag)
        channel = await _bounded_call(monitor.get_ready_channel(), _PROBE_TIMEOUT_SECONDS)
        if not monitor.is_registered(channel):
            raise ConnectionError("Content consumer registration unavailable")
        monitor.health.healthy = True
        tasks.add(asyncio.create_task(publisher.run(stop, settings.outbox_poll_interval_seconds)))
        tasks.add(asyncio.create_task(monitor.run(stop)))
        for task in tasks:
            task.add_done_callback(_observe_task)
        app.state.session_factory = sessions
        app.state.search_client = search
        app.state.runtime = (engine, storage, search, subscription, publisher, monitor, tasks)
        app.state.ready = True
        yield
    finally:
        app.state.ready = False
        stop.set()
        if subscription is not None:
            try:
                queue = await _bounded_call(
                    subscription.channel.get_queue(INPUT_QUEUE, ensure=True),
                    _CLEANUP_TIMEOUT_SECONDS
                )
                await _bounded_call(queue.cancel(subscription.consumer_tag), _CLEANUP_TIMEOUT_SECONDS)
            except Exception as error:  # noqa: BLE001 - continue cleanup without leaking details.
                logger.warning("Consumer cancellation failed (%s)", type(error).__name__)
        await _bounded_shutdown(tasks | inflight, _DRAIN_TIMEOUT_SECONDS)
        try:
            await stack.aclose()
        finally:
            app.state.session_factory = None
            app.state.search_client = None


def create_app(
        *,
        session_factory: Callable[[], AbstractAsyncContextManager[AsyncSession]] | None = None,
        search_client: SearchClient | None = None,
        managed: bool = False,
        settings: ManagedContentSettings | None = None,
) -> FastAPI:
    """Build the injectable API or a managed process with lifespan resources."""
    if managed and (session_factory is not None or search_client is not None):
        raise ValueError("Managed lifecycle cannot use injected adapters")
    if settings is not None and (not managed or not isinstance(settings, ManagedContentSettings)):
        raise ValueError("Managed lifecycle requires managed deployment settings")
    app = FastAPI(lifespan=_managed_lifespan if managed else None)
    app.state.session_factory = session_factory
    app.state.search_client = search_client
    app.state.managed_settings = settings
    app.include_router(router)

    @app.get("/health", include_in_schema=False)
    async def healthcheck() -> dict[str, str]:
        if not getattr(app.state, "ready", False):
            raise HTTPException(status_code=503, detail="Content unavailable")
        engine, storage, search, subscription, publisher, monitor, tasks = app.state.runtime
        if (subscription.connection.is_closed or not subscription.connection.connected.is_set()
                or subscription.channel.is_closed
                or subscription.publisher_channel.is_closed or any(task.done() for task in tasks)
                or not publisher.health.healthy or not monitor.health.healthy):
            raise HTTPException(status_code=503, detail="Content unavailable")
        try:
            async def probe():
                channel = await monitor.get_ready_channel()
                if not monitor.is_registered(channel):
                    raise RuntimeError("Consumer unavailable")
                queue = await subscription.channel.get_queue(INPUT_QUEUE, ensure=True)
                await queue.declare()
                await database_healthcheck(engine)
                await storage.healthcheck()
                await search.validate_deployment_index(app.state.managed_settings.elasticsearch_index_uuid)
                return channel
            channel = await _bounded_call(probe(), _PROBE_TIMEOUT_SECONDS)
        except Exception as error:
            raise HTTPException(status_code=503, detail="Content unavailable") from error
        if (not monitor.is_registered(channel) or any(task.done() for task in tasks)
                or not publisher.health.healthy or not monitor.health.healthy):
            raise HTTPException(status_code=503, detail="Content unavailable")
        return {"status": "ok"}

    return app


def create_managed_app() -> FastAPI:
    """Create the managed application for the ASGI server factory."""
    return create_app(managed=True)
