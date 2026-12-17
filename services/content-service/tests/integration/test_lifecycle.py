"""Managed lifecycle against explicitly isolated Content services."""

import asyncio
import os
import sys
from uuid import uuid4

import aio_pika
import httpx
import pytest
from sqlalchemy import select

from crawler_content.app import create_app
from crawler_content.models import Page
from crawler_content.search.client import IncompatibleMappingError, SearchClient
from crawler_content.settings import ManagedContentSettings

from . import test_broker_delivery, test_search_client, test_storage
from .test_persistence import page_event

broker_channel = test_broker_delivery.broker_channel
defined_content_topology = test_broker_delivery.defined_content_topology
isolated_search_index = test_search_client.isolated_search_index
storage_bucket = test_storage.storage_bucket
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


def configured(database, bucket, index, index_uuid):
    _, name, endpoint, access, secret = bucket
    return ManagedContentSettings(
        database_url=database, rabbitmq_url=os.environ["CONTENT_TEST_RABBITMQ_URL"],
        elasticsearch_url=os.environ["CONTENT_TEST_ELASTICSEARCH_URL"],
        elasticsearch_index=index, elasticsearch_index_uuid=index_uuid,
        object_storage_endpoint=endpoint, object_storage_access_key=access,
        object_storage_secret_key=secret, object_storage_bucket=name, outbox_poll_interval_seconds=0.1,
    )


async def test_wrong_uuid_fails_before_subscription(isolated_database, isolated_search_index, storage_bucket, monkeypatch):
    from crawler_content import app as module

    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    opened = []
    monkeypatch.setattr(module, "open_subscription", lambda *a, **k: opened.append(True))
    app = create_app(managed=True, settings=configured(isolated_database, storage_bucket, index, "wrong"))
    with pytest.raises(IncompatibleMappingError):
        async with app.router.lifespan_context(app):
            pytest.fail("startup must fail")
    assert opened == []
    assert not app.state.ready and app.state.session_factory is None


async def test_lifecycle_readiness_delivery_and_shutdown(
    isolated_database, isolated_search_index, storage_bucket, defined_content_topology, broker_channel,
):
    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    config = configured(isolated_database, storage_bucket, index, index_uuid)
    app = create_app(managed=True, settings=config)
    s3, bucket, *_ = storage_bucket
    event = page_event().model_copy(update={"content_ref": uuid4().hex})
    await s3.put_object(Bucket=bucket, Key=event.content_ref, Body=b"<title>Title</title><p>Text body</p>")
    exchanges, _ = defined_content_topology
    output = await broker_channel.declare_queue(exclusive=True, auto_delete=True)
    await output.bind(exchanges["crawler.topic"], routing_key="links.extracted")
    await output.bind(exchanges["crawler.topic"], routing_key="page.processed")
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            async def ready():
                while (await http.get("/health")).status_code != 200:
                    await asyncio.sleep(0.05)
            await asyncio.wait_for(ready(), 10)
            await exchanges["crawler.topic"].publish(
                aio_pika.Message(event.model_dump_json().encode(), message_id=str(event.event_id)), "page.fetched")

            async def indexed():
                while True:
                    async with app.state.session_factory() as session:
                        page = await session.scalar(select(Page).where(Page.url_id == event.url_id))
                        if page is not None and page.processing_state == "indexed":
                            return page.id
                    await asyncio.sleep(0.05)
            page_id = await asyncio.wait_for(indexed(), 15)
            assert await client.exists(index=index, id=str(page_id))
            assert (await http.get("/health")).status_code == 200
            subscription = app.state.runtime[3]
            input_queue = await subscription.channel.get_queue("page.fetched.content.queue", ensure=True)
            await input_queue.cancel(subscription.consumer_tag)
            assert (await http.get("/health")).status_code == 503
        subscription = app.state.runtime[3]
        tasks = app.state.runtime[-1]
    assert subscription.connection.is_closed
    assert all(task.done() for task in tasks)
    assert app.state.session_factory is None and not app.state.ready


async def test_replaced_index_fails_closed_and_replays_original_delivery(
        isolated_database, isolated_search_index, storage_bucket, defined_content_topology, broker_channel):
    from sqlalchemy import func

    from crawler_content.messaging.replay import replay_delivery
    from crawler_content.models import OutboxEvent, ProcessedEvent

    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    original = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    app = create_app(managed=True, settings=configured(isolated_database, storage_bucket, index, original))
    s3, bucket, *_ = storage_bucket
    event = page_event().model_copy(update={"content_ref": uuid4().hex})
    body = event.model_dump_json().encode()
    await s3.put_object(Bucket=bucket, Key=event.content_ref, Body=b"<p>Text body</p>")
    exchanges, queues = defined_content_topology
    async with app.router.lifespan_context(app):  # noqa: SIM117
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            await client.indices.delete(index=index)
            await SearchClient(client, index).ensure_index()
            replacement = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
            await exchanges["crawler.topic"].publish(aio_pika.Message(body, message_id=str(event.event_id)), "page.fetched")
            async with queues["page.fetched.content.dlq"].iterator() as messages:
                dead = await asyncio.wait_for(anext(messages), 20)
                assert dead.message_id == str(event.event_id) and dead.body == body
                async with app.state.session_factory() as session:
                    page = await session.scalar(select(Page).where(Page.url_id == event.url_id))
                    assert page.processing_state == "indexing_pending"
                    assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
                        ProcessedEvent.event_id == event.event_id)) == 1
                    assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
                        OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
                    page_id = page.id
                assert not await client.exists(index=index, id=str(page_id))
                assert (await http.get("/health")).status_code == 503
                await exchanges["crawler.topic"].publish(
                    aio_pika.Message(body, message_id=str(event.event_id)), "page.fetched")
                repeated = await asyncio.wait_for(anext(messages), 20)
                assert repeated.message_id == str(event.event_id) and repeated.body == body
                await repeated.ack()
                async with app.state.session_factory() as session:
                    assert (await session.get(Page, page_id)).processing_state == "indexing_pending"
                    assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
                        OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
                assert not await client.exists(index=index, id=str(page_id))
                await dead.nack(requeue=True)
    dead = await queues["page.fetched.content.dlq"].get(timeout=3)
    await replay_delivery(dead, broker_channel.default_exchange)
    recovered = create_app(managed=True, settings=configured(isolated_database, storage_bucket, index, replacement))
    async with recovered.router.lifespan_context(recovered):
        async def completed():
            while True:
                async with recovered.state.session_factory() as session:
                    page = await session.scalar(select(Page).where(Page.url_id == event.url_id))
                    if page is not None and page.processing_state == "indexed":
                        routes = (await session.scalars(select(OutboxEvent.routing_key).where(
                            OutboxEvent.payload["url_id"].astext == str(event.url_id)))).all()
                        assert sorted(routes) == ["links.extracted", "page.processed"]
                        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
                            ProcessedEvent.event_id == event.event_id)) == 1
                        return
                await asyncio.sleep(.05)
        await asyncio.wait_for(completed(), 20)
        assert await client.exists(index=index, id=str(page_id))


async def test_shutdown_requeues_unfinished_delivery(
    isolated_database, isolated_search_index, storage_bucket, defined_content_topology, monkeypatch,
):
    from crawler_content import app as module
    from crawler_content.application.processing import ContentProcessor

    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    started, never = asyncio.Event(), asyncio.Event()

    async def blocked(_self, _event):
        started.set()
        await never.wait()

    monkeypatch.setattr(ContentProcessor, "process", blocked)
    monkeypatch.setattr(module, "_DRAIN_TIMEOUT_SECONDS", 0.1)
    app = create_app(managed=True, settings=configured(isolated_database, storage_bucket, index, index_uuid))
    event = page_event()
    body = event.model_dump_json().encode()
    exchanges, queues = defined_content_topology
    async with app.router.lifespan_context(app):
        await exchanges["crawler.topic"].publish(aio_pika.Message(body), "page.fetched")
        await asyncio.wait_for(started.wait(), 10)
    message = await queues["page.fetched.content.queue"].get(timeout=5)
    assert message.redelivered and message.body == body
    await message.ack()


async def test_shutdown_terminates_stuck_extraction_and_requeues(
    isolated_database, isolated_search_index, storage_bucket, defined_content_topology, monkeypatch,
):
    from crawler_content import app as module

    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    s3, bucket, *_ = storage_bucket
    event = page_event().model_copy(update={"content_ref": uuid4().hex})
    await s3.put_object(Bucket=bucket, Key=event.content_ref, Body=b"<p>Text</p>")
    started = asyncio.Event()
    children = []
    real_spawn = asyncio.create_subprocess_exec

    async def stalled(*args, **kwargs):
        if len(args) > 2 and args[1:3] == ("-m", "crawler_content.domain.extraction_worker"):
            child = await real_spawn(sys.executable, "-c", "import time; time.sleep(15)", **kwargs)
            children.append(child)
            started.set()
            return child
        return await real_spawn(*args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", stalled)
    monkeypatch.setattr(module, "_DRAIN_TIMEOUT_SECONDS", 0.1)
    app = create_app(managed=True, settings=configured(isolated_database, storage_bucket, index, index_uuid))
    exchanges, queues = defined_content_topology
    body = event.model_dump_json().encode()
    try:
        async with app.router.lifespan_context(app):
            await exchanges["crawler.topic"].publish(aio_pika.Message(body), "page.fetched")
            await asyncio.wait_for(started.wait(), 10)
        assert children[0].returncode is not None
        message = await queues["page.fetched.content.queue"].get(timeout=5)
        assert message.redelivered and message.body == body
        await message.ack()
    finally:
        for child in children:
            if child.returncode is None:
                child.kill()
                await child.wait()


@pytest.mark.parametrize("container", [
    "content-pv1-isolated", "content-pv1-minio", "content-pv1-es", "content-pv1-rabbit-test",
])
async def test_readiness_recovers_from_real_backend_outage(
    container, isolated_database, isolated_search_index, storage_bucket, defined_content_topology,
):
    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    app = create_app(managed=True, settings=configured(isolated_database, storage_bucket, index, index_uuid))

    async def docker(action):
        proc = await asyncio.create_subprocess_exec(
            "docker", action, container, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE,
        )
        _, err = await asyncio.wait_for(proc.communicate(), 10)
        assert proc.returncode == 0, err.decode(errors="replace")

    async with app.router.lifespan_context(app):  # noqa: SIM117
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
            async def wait_status(expected):
                while (await http.get("/health")).status_code != expected:
                    await asyncio.sleep(0.1)
            await asyncio.wait_for(wait_status(200), 15)
            await docker("pause")
            try:
                await asyncio.wait_for(wait_status(503), 15)
            finally:
                await docker("unpause")
            await asyncio.wait_for(wait_status(200), 30)


async def test_subscription_recovers_and_redelivers_unacknowledged_message(
    isolated_database, isolated_search_index, storage_bucket, defined_content_topology, monkeypatch,
):
    from crawler_content.application.processing import (
        ContentProcessor,
        ProcessingResult,
    )

    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    first, release, second = asyncio.Event(), asyncio.Event(), asyncio.Event()
    received = []

    async def process(_self, event):
        received.append(event.event_id)
        if len(received) == 1:
            first.set()
            await release.wait()
        else:
            second.set()
        return ProcessingResult.IGNORED

    monkeypatch.setattr(ContentProcessor, "process", process)
    app = create_app(managed=True, settings=configured(isolated_database, storage_bucket, index, index_uuid))
    event = page_event()
    exchanges, _ = defined_content_topology
    try:
        async with app.router.lifespan_context(app):  # noqa: SIM117
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
                async def wait_status(expected):
                    while (await http.get("/health")).status_code != expected:
                        await asyncio.sleep(0.05)
                await asyncio.wait_for(wait_status(200), 10)
                await exchanges["crawler.topic"].publish(
                    aio_pika.Message(event.model_dump_json().encode(), message_id=str(event.event_id)),
                    "page.fetched",
                )
                await asyncio.wait_for(first.wait(), 10)
                subscription = app.state.runtime[3]
                underlay = await subscription.channel.get_underlay_channel()
                await underlay.basic_cancel(subscription.consumer_tag)
                await asyncio.wait_for(wait_status(503), 10)
                await subscription.connection.transport.connection.close()
                release.set()
                await asyncio.wait_for(second.wait(), 20)
                await asyncio.wait_for(wait_status(200), 20)
                assert received == [event.event_id, event.event_id]
    finally:
        release.set()
