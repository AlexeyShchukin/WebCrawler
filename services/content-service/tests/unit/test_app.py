"""Managed Content lifecycle and startup ordering."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from crawler_content.app import create_app
from crawler_content.search.client import IncompatibleMappingError
from crawler_content.settings import ManagedContentSettings


def settings():
    return ManagedContentSettings(
        database_url="postgresql+asyncpg://u:p@localhost/content_db", rabbitmq_url="amqp://localhost/",
        elasticsearch_url="http://localhost:9200", elasticsearch_index="pages", elasticsearch_index_uuid="abc",
        object_storage_endpoint="http://localhost:9000", object_storage_access_key="key",
        object_storage_secret_key="secret", object_storage_bucket="bucket",
    )


@pytest.mark.asyncio
async def test_uuid_failure_cleans_resources_before_any_worker(monkeypatch):
    from crawler_content import app as module

    engine = MagicMock(dispose=AsyncMock())
    storage = MagicMock(healthcheck=AsyncMock())
    closed = AsyncMock()

    @asynccontextmanager
    async def open_storage(_settings):
        try:
            yield storage
        finally:
            await closed()

    @asynccontextmanager
    async def reject_search(_settings):
        raise IncompatibleMappingError("wrong identity")
        yield

    subscribe = MagicMock()
    publisher = MagicMock()
    monkeypatch.setattr(module, "create_engine", lambda _: engine)
    monkeypatch.setattr(module, "create_session_factory", lambda _: MagicMock())
    monkeypatch.setattr(module, "database_healthcheck", AsyncMock())
    monkeypatch.setattr(module, "ObjectStorage", open_storage)
    monkeypatch.setattr(module, "open_search_client", reject_search)
    monkeypatch.setattr(module, "open_subscription", subscribe)
    monkeypatch.setattr(module, "OutboxPublisher", publisher)
    app = create_app(managed=True, settings=settings())
    with pytest.raises(IncompatibleMappingError):
        async with app.router.lifespan_context(app):
            pytest.fail("startup must fail")
    subscribe.assert_not_called()
    publisher.assert_not_called()
    closed.assert_awaited_once()
    engine.dispose.assert_awaited_once()


@pytest.mark.asyncio
async def test_subscription_setup_failure_closes_all_open_resources(monkeypatch):
    from crawler_content import app as module

    engine = MagicMock(dispose=AsyncMock())
    storage = MagicMock(healthcheck=AsyncMock())
    closed_storage, closed_search = AsyncMock(), AsyncMock()

    @asynccontextmanager
    async def open_storage(_settings):
        try:
            yield storage
        finally:
            await closed_storage()

    @asynccontextmanager
    async def open_search(_settings):
        try:
            yield MagicMock()
        finally:
            await closed_search()

    @asynccontextmanager
    async def fail_subscription(*_args, **_kwargs):
        raise ConnectionError("broker setup failed")
        yield

    monkeypatch.setattr(module, "create_engine", lambda _: engine)
    monkeypatch.setattr(module, "create_session_factory", lambda _: MagicMock())
    monkeypatch.setattr(module, "database_healthcheck", AsyncMock())
    monkeypatch.setattr(module, "ObjectStorage", open_storage)
    monkeypatch.setattr(module, "open_search_client", open_search)
    monkeypatch.setattr(module, "open_subscription", fail_subscription)
    app = create_app(managed=True, settings=settings())
    with pytest.raises(ConnectionError):
        async with app.router.lifespan_context(app):
            pytest.fail("startup must fail")
    closed_search.assert_awaited_once()
    closed_storage.assert_awaited_once()
    engine.dispose.assert_awaited_once()


def test_managed_lifecycle_rejects_unmanaged_settings():
    from crawler_content.settings import ContentSettings

    with pytest.raises(ValueError, match="managed deployment settings"):
        create_app(managed=True, settings=ContentSettings.model_construct())


@pytest.mark.asyncio
async def test_readiness_rejects_terminated_background_task():
    app = create_app()
    app.state.ready = True
    healthy = SimpleNamespace(health=SimpleNamespace(healthy=True))
    connection = SimpleNamespace(is_closed=False, connected=SimpleNamespace(is_set=lambda: True))
    channel = SimpleNamespace(is_closed=False)
    subscription = SimpleNamespace(connection=connection, channel=channel, publisher_channel=channel)
    task = SimpleNamespace(done=lambda: True)
    app.state.runtime = (object(), object(), object(), subscription, healthy, healthy, (task,))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health")
    assert response.status_code == 503


@pytest.mark.asyncio
async def test_shutdown_does_not_wait_indefinitely_for_cancellation_resistant_task(monkeypatch):
    from crawler_content import app as module

    started, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def resistant():
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            await release.wait()

    task = asyncio.create_task(resistant())
    await started.wait()
    monkeypatch.setattr(module, "_CANCEL_TIMEOUT_SECONDS", 0.01)
    try:
        await asyncio.wait_for(module._bounded_shutdown({task}, 0.01), 1)
        assert cancelled.is_set() and not task.done()
    finally:
        release.set()
        await task


@pytest.mark.asyncio
async def test_resistant_resource_close_does_not_skip_other_resources(monkeypatch):
    from crawler_content import app as module

    engine = MagicMock(dispose=AsyncMock())
    storage_closed = asyncio.Event()
    close_started, close_cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    @asynccontextmanager
    async def open_storage(_settings):
        try:
            yield MagicMock(healthcheck=AsyncMock())
        finally:
            storage_closed.set()

    @asynccontextmanager
    async def open_search(_settings):
        try:
            yield MagicMock()
        finally:
            close_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                close_cancelled.set()
                await release.wait()

    @asynccontextmanager
    async def fail_subscription(*_args, **_kwargs):
        raise ConnectionError("broker setup failed")
        yield

    monkeypatch.setattr(module, "create_engine", lambda _: engine)
    monkeypatch.setattr(module, "create_session_factory", lambda _: MagicMock())
    monkeypatch.setattr(module, "database_healthcheck", AsyncMock())
    monkeypatch.setattr(module, "ObjectStorage", open_storage)
    monkeypatch.setattr(module, "open_search_client", open_search)
    monkeypatch.setattr(module, "open_subscription", fail_subscription)
    monkeypatch.setattr(module, "_CLEANUP_TIMEOUT_SECONDS", 0.01)
    monkeypatch.setattr(module, "_CANCEL_TIMEOUT_SECONDS", 0.01)
    app = create_app(managed=True, settings=settings())
    try:
        with pytest.raises(ConnectionError):
            async with app.router.lifespan_context(app):
                pytest.fail("startup must fail")
        assert close_started.is_set() and close_cancelled.is_set()
        assert storage_closed.is_set()
        engine.dispose.assert_awaited_once()
    finally:
        release.set()
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_lifecycle_closes_resources_with_resistant_delivery(monkeypatch):
    from crawler_content import app as module

    order = []
    started, cancelled, release, finished = (asyncio.Event() for _ in range(4))
    delivery = None

    async def resistant_delivery():
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            await release.wait()
        finally:
            finished.set()

    async def dispose():
        order.append("engine")

    engine = MagicMock(dispose=AsyncMock(side_effect=dispose))

    @asynccontextmanager
    async def resource(name, value):
        try:
            yield value
        finally:
            order.append(name)

    queue = SimpleNamespace(cancel=AsyncMock())
    channel = SimpleNamespace(get_queue=AsyncMock(return_value=queue))
    subscription = SimpleNamespace(channel=channel, consumer_tag="tag", topic=object())

    @asynccontextmanager
    async def open_subscription(*_args, inflight, **_kwargs):
        nonlocal delivery
        delivery = asyncio.create_task(resistant_delivery())
        inflight.add(delivery)
        try:
            yield subscription
        finally:
            order.append("subscription")

    class Worker:
        health = SimpleNamespace(healthy=True)

        async def run(self, stop, *_args):
            await stop.wait()

    class Monitor(Worker):
        def __init__(self, *_args):
            self.health = SimpleNamespace(healthy=True)

        async def get_ready_channel(self):
            return channel

        def is_registered(self, _channel):
            return True

    monkeypatch.setattr(module, "create_engine", lambda _: engine)
    monkeypatch.setattr(module, "create_session_factory", lambda _: MagicMock())
    monkeypatch.setattr(module, "database_healthcheck", AsyncMock())
    monkeypatch.setattr(module, "ObjectStorage", lambda _: resource("storage", MagicMock(healthcheck=AsyncMock())))
    monkeypatch.setattr(module, "open_search_client", lambda _: resource("search", MagicMock()))
    monkeypatch.setattr(module, "open_subscription", open_subscription)
    monkeypatch.setattr(module, "OutboxPublisher", lambda *_args: Worker())
    monkeypatch.setattr(module, "ConsumerSubscriptions", Monitor)
    monkeypatch.setattr(module, "_DRAIN_TIMEOUT_SECONDS", 0.01)
    monkeypatch.setattr(module, "_CANCEL_TIMEOUT_SECONDS", 0.01)
    app = create_app(managed=True, settings=settings())
    try:
        async with app.router.lifespan_context(app):
            await asyncio.wait_for(started.wait(), 1)
        assert cancelled.is_set() and not delivery.done()
        assert order == ["subscription", "search", "storage", "engine"]
        queue.cancel.assert_awaited_once_with("tag")
        assert not app.state.ready and app.state.session_factory is None
    finally:
        release.set()
        if delivery is not None:
            await asyncio.wait_for(finished.wait(), 1)
            await delivery


@pytest.mark.asyncio
async def test_lifecycle_clears_state_after_cleanup_error(monkeypatch):
    from crawler_content import app as module

    engine = MagicMock(dispose=AsyncMock())
    storage_closed = asyncio.Event()

    @asynccontextmanager
    async def open_storage(_settings):
        try:
            yield MagicMock(healthcheck=AsyncMock())
        finally:
            storage_closed.set()

    @asynccontextmanager
    async def open_search(_settings):
        try:
            yield MagicMock()
        finally:
            raise RuntimeError("close failed")

    queue = SimpleNamespace(cancel=AsyncMock())
    channel = SimpleNamespace(get_queue=AsyncMock(return_value=queue))
    subscription = SimpleNamespace(channel=channel, consumer_tag="tag", topic=object())

    @asynccontextmanager
    async def open_subscription(*_args, **_kwargs):
        yield subscription

    class Worker:
        health = SimpleNamespace(healthy=True)

        async def run(self, stop, *_args):
            await stop.wait()

    class Monitor(Worker):
        def __init__(self, *_args):
            self.health = SimpleNamespace(healthy=True)

        async def get_ready_channel(self):
            return channel

        def is_registered(self, _channel):
            return True

    monkeypatch.setattr(module, "create_engine", lambda _: engine)
    monkeypatch.setattr(module, "create_session_factory", lambda _: MagicMock())
    monkeypatch.setattr(module, "database_healthcheck", AsyncMock())
    monkeypatch.setattr(module, "ObjectStorage", open_storage)
    monkeypatch.setattr(module, "open_search_client", open_search)
    monkeypatch.setattr(module, "open_subscription", open_subscription)
    monkeypatch.setattr(module, "OutboxPublisher", lambda *_args: Worker())
    monkeypatch.setattr(module, "ConsumerSubscriptions", Monitor)
    app = create_app(managed=True, settings=settings())
    with pytest.raises(RuntimeError, match="close failed"):
        async with app.router.lifespan_context(app):
            assert app.state.session_factory is not None
    assert storage_closed.is_set()
    engine.dispose.assert_awaited_once()
    assert not app.state.ready
    assert app.state.session_factory is None and app.state.search_client is None


@pytest.mark.asyncio
@pytest.mark.parametrize("dependency", ["database", "storage", "search", "broker", "subscription", "publisher", "monitor"])
async def test_readiness_recovers_after_repeated_failures(monkeypatch, dependency):
    from crawler_content import app as module

    failing = False

    async def probe(name):
        if failing and dependency == name:
            raise ConnectionError("temporarily unavailable")

    class Channel:
        is_closed = False

        async def get_queue(self, *_args, **_kwargs):
            async def declare():
                await probe("broker")
            return SimpleNamespace(declare=declare)

    channel = Channel()
    connection = SimpleNamespace(is_closed=False, connected=SimpleNamespace(is_set=lambda: True))
    subscription = SimpleNamespace(connection=connection, channel=channel, publisher_channel=channel)

    class Monitor:
        health = SimpleNamespace(healthy=True)

        async def get_ready_channel(self):
            return channel

        def is_registered(self, _channel):
            return not (failing and dependency == "subscription")

    publisher = SimpleNamespace(health=SimpleNamespace(healthy=True))
    monitor = Monitor()
    storage = SimpleNamespace(healthcheck=lambda: probe("storage"))
    search = SimpleNamespace(validate_deployment_index=lambda _uuid: probe("search"))
    monkeypatch.setattr(module, "database_healthcheck", lambda _engine: probe("database"))
    app = create_app()
    app.state.ready = True
    app.state.managed_settings = SimpleNamespace(elasticsearch_index_uuid="uuid")
    app.state.runtime = (object(), storage, search, subscription, publisher, monitor, ())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/health")).status_code == 200
        for _ in range(2):
            failing = True
            publisher.health.healthy = dependency != "publisher"
            monitor.health.healthy = dependency != "monitor"
            assert (await client.get("/health")).status_code == 503
            failing = False
            publisher.health.healthy = True
            monitor.health.healthy = True
            assert (await client.get("/health")).status_code == 200
