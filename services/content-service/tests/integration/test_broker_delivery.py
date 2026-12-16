"""Confirmed Content DLQ handoff against an explicitly configured test broker."""
import asyncio
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import urlparse
from uuid import uuid4

import aio_pika
import pytest
import pytest_asyncio

from crawler_content.messaging.consumer import CONSUMER_NAME, consumer_callback

from . import test_persistence, test_search_client

sessions = test_persistence.sessions
isolated_search_index = test_search_client.isolated_search_index
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def restart_disposable_broker(endpoint):
    container = os.environ["CONTENT_TEST_BROKER_CONTAINER"]
    assert container == "content-pv1-rabbit-test"
    parsed = urlparse(endpoint)
    assert parsed.hostname == "127.0.0.1" and parsed.port == 15673
    restart = await asyncio.create_subprocess_exec(
        "docker", "restart", container, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(restart.communicate(), 40)
    assert restart.returncode == 0, (stdout, stderr)

    async def reconnect():
        while True:
            try:
                return await asyncio.wait_for(aio_pika.connect_robust(endpoint, fail_fast=True), 3)
            except (OSError, ConnectionError, TimeoutError):
                await asyncio.sleep(0.2)

    return await asyncio.wait_for(reconnect(), 40)


@pytest_asyncio.fixture
async def broker_channel():
    endpoint = os.environ["CONTENT_TEST_RABBITMQ_URL"]
    connection = await aio_pika.connect_robust(endpoint)
    try:
        yield await connection.channel(publisher_confirms=True, on_return_raises=True)
    finally:
        await connection.close()


@pytest.mark.parametrize("route_exists", [True, False])
async def test_confirmed_dlq_handoff_or_unroutable_requeue(broker_channel, route_exists):
    channel = broker_channel
    exchange = await channel.declare_exchange("content-test-" + uuid4().hex, aio_pika.ExchangeType.TOPIC,
                                              auto_delete=True)
    inbox = await channel.declare_queue(exclusive=True, auto_delete=True)
    dead = await channel.declare_queue(exclusive=True, auto_delete=True)
    if route_exists:
        await dead.bind(exchange, routing_key=CONSUMER_NAME)
    body = b"malformed test event"
    await channel.default_exchange.publish(aio_pika.Message(body, message_id="test-original"), inbox.name)
    original = await inbox.get(timeout=3)
    await consumer_callback(SimpleNamespace(process=AsyncMock()), exchange, concurrency=1, requeue_delay=0)(original)
    if route_exists:
        moved = await dead.get(timeout=3)
        assert moved.body == body
        assert moved.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
        assert moved.headers["original_message_id"] == "test-original"
        await moved.ack()
        assert await inbox.get(timeout=3, fail=False) is None
    else:
        redelivered = await inbox.get(timeout=3)
        assert redelivered.body == body
        assert redelivered.redelivered
        await redelivered.ack()
        assert await dead.get(timeout=3, fail=False) is None

async def test_failed_page_redelivery_does_not_duplicate_failure_event(broker_channel, sessions):
    from sqlalchemy import func, select

    from crawler_content.application.persistence import ContentPersistence
    from crawler_content.application.processing import ContentProcessor
    from crawler_content.models import OutboxEvent
    from crawler_content.storage import ObjectNotFoundError

    from .test_persistence import page_event

    event = page_event()
    body = event.model_dump_json().encode()
    storage = SimpleNamespace(read=AsyncMock(side_effect=ObjectNotFoundError()))
    processor = ContentProcessor(ContentPersistence(sessions), storage, AsyncMock(), AsyncMock(), 50)
    failed_exchange = SimpleNamespace(publish=AsyncMock(side_effect=ConnectionError()))
    delivery = SimpleNamespace(body=body, message_id=str(event.event_id), ack=AsyncMock(), nack=AsyncMock())
    await consumer_callback(processor, failed_exchange, concurrency=1, requeue_delay=0)(delivery)
    delivery.ack.assert_not_awaited()
    delivery.nack.assert_awaited_once_with(requeue=True)

    channel = broker_channel
    exchange = await channel.declare_exchange("content-test-" + uuid4().hex, aio_pika.ExchangeType.TOPIC,
                                              auto_delete=True)
    dead = await channel.declare_queue(exclusive=True, auto_delete=True)
    await dead.bind(exchange, routing_key=CONSUMER_NAME)
    redelivery = SimpleNamespace(body=body, message_id=str(event.event_id), ack=AsyncMock(), nack=AsyncMock())
    await consumer_callback(processor, exchange, concurrency=1, requeue_delay=0)(redelivery)
    redelivery.ack.assert_awaited_once()
    assert (await dead.get(timeout=3)).body == body
    assert storage.read.await_count == 1
    async with sessions() as session:
        count = await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id), OutboxEvent.routing_key == "page.failed"))
        assert count == 1


async def test_parsing_failure_survives_failed_dlq_handoff_and_redelivery(broker_channel, sessions):
    from sqlalchemy import func, select

    from crawler_content.application.persistence import ContentPersistence
    from crawler_content.application.processing import ContentProcessor
    from crawler_content.domain.isolated_extraction import extract_isolated
    from crawler_content.domain.types import ExtractionLimits
    from crawler_content.models import OutboxEvent, Page, ProcessedEvent

    from .test_persistence import page_event

    event = page_event().model_copy(update={"content_type": "text/html; charset=utf-7"})
    body = event.model_dump_json().encode()
    storage = SimpleNamespace(read=AsyncMock(return_value=b"<p>+2AA-</p>"))

    async def extract(raw, content_type, url):
        return await extract_isolated(raw, url, content_type, ExtractionLimits())

    processor = ContentProcessor(ContentPersistence(sessions), storage, AsyncMock(), extract, 50)
    failed = SimpleNamespace(publish=AsyncMock(side_effect=ConnectionError()))
    channel = broker_channel
    inbox = await channel.declare_queue(exclusive=True, auto_delete=True)
    await channel.default_exchange.publish(aio_pika.Message(body, message_id=str(event.event_id)), inbox.name)
    first = await inbox.get(timeout=3)
    await consumer_callback(processor, failed, concurrency=1, requeue_delay=0)(first)
    second = await inbox.get(timeout=3)
    assert second.redelivered and second.message_id == str(event.event_id) and second.body == body
    exchange = await channel.declare_exchange("content-test-" + uuid4().hex, aio_pika.ExchangeType.TOPIC,
                                              auto_delete=True)
    dead = await channel.declare_queue(exclusive=True, auto_delete=True)
    await dead.bind(exchange, routing_key=CONSUMER_NAME)
    await consumer_callback(processor, exchange, concurrency=1, requeue_delay=0)(second)
    delivery = await dead.get(timeout=3)
    assert delivery.message_id == str(event.event_id) and delivery.body == body
    await delivery.ack()
    async with sessions() as session:
        page = await session.scalar(select(Page).where(Page.url_id == event.url_id))
        assert page.processing_state == "failed" and page.error_category == "parsing"
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id == event.event_id)) == 1
        rows = (await session.scalars(select(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id)))).all()
        assert len(rows) == 1 and rows[0].routing_key == "page.failed"
        assert rows[0].payload["stage"] == "content" and rows[0].payload["category"] == "parsing"
    storage.read.assert_awaited_once()


@pytest_asyncio.fixture
async def defined_content_topology(broker_channel):
    """Create exact repository topology only on an explicitly disposable broker."""
    import json
    from pathlib import Path

    if os.environ.get("CONTENT_TEST_DISPOSABLE_BROKER") != "1":
        pytest.skip("Exact topology test requires an explicitly disposable broker")
    root = Path(__file__).resolve().parents[4]
    definitions = json.loads((root / "infrastructure/rabbitmq/definitions.json").read_text(encoding="utf-8"))
    channel = broker_channel
    exchanges = {}
    for item in definitions["exchanges"]:
        if item["name"] in {"crawler.topic", "crawler.dlx"}:
            exchanges[item["name"]] = await channel.declare_exchange(
                item["name"], item["type"], durable=item["durable"], auto_delete=item["auto_delete"])
    queues = {}
    for item in definitions["queues"]:
        if item["name"] in {"page.fetched.content.queue", "page.fetched.content.dlq"}:
            queues[item["name"]] = await channel.declare_queue(
                item["name"], durable=item["durable"], auto_delete=item["auto_delete"], arguments=item["arguments"])
    for item in definitions["bindings"]:
        if item["source"] in exchanges and item["destination"] in queues:
            await queues[item["destination"]].bind(exchanges[item["source"]], routing_key=item["routing_key"])
    for queue in queues.values():
        await queue.purge()
    return exchanges, queues


async def test_real_input_subscription_routes_and_restores_after_reconnect(defined_content_topology):
    import asyncio

    from crawler_content.application.processing import ProcessingResult
    from crawler_content.messaging.subscriptions import (
        open_subscription,
    )

    from .test_persistence import page_event

    exchanges, queues = defined_content_topology
    calls = asyncio.Queue()
    async def process(item):
        await calls.put(item)
        return ProcessingResult.COMPLETED
    item = page_event()
    processor = SimpleNamespace(process=process)
    async with open_subscription(os.environ["CONTENT_TEST_RABBITMQ_URL"], processor,
                                 prefetch_count=2, concurrency=1) as subscription:
        await exchanges["crawler.topic"].publish(aio_pika.Message(item.model_dump_json().encode()), "page.fetched")
        assert await asyncio.wait_for(calls.get(), 5) == item
        await subscription.connection.reconnect()
        await subscription.channel.ready()
        await exchanges["crawler.topic"].publish(aio_pika.Message(item.model_dump_json().encode()), "page.fetched")
        assert await asyncio.wait_for(calls.get(), 5) == item
        await exchanges["crawler.topic"].publish(aio_pika.Message(b"not-json"), "page.fetched")
        for _ in range(100):
            received = await queues["page.fetched.content.dlq"].get(fail=False)
            if received:
                break
            await asyncio.sleep(0.05)
        else:
            pytest.fail("Malformed event did not reach the configured DLQ")
        assert received.body == b"not-json"
        await received.ack()


async def test_exhausted_delivery_reaches_defined_dlq(defined_content_topology):
    import asyncio

    from crawler_content.messaging.subscriptions import open_subscription

    from .test_persistence import page_event

    exchanges, queues = defined_content_topology
    item = page_event()
    processor = SimpleNamespace(process=AsyncMock(side_effect=TimeoutError("temporary")))
    async with open_subscription(os.environ["CONTENT_TEST_RABBITMQ_URL"], processor,
                                 prefetch_count=1, concurrency=1):
        await exchanges["crawler.topic"].publish(aio_pika.Message(item.model_dump_json().encode()), "page.fetched")
        for _ in range(100):
            received = await queues["page.fetched.content.dlq"].get(fail=False)
            if received:
                break
            await asyncio.sleep(0.05)
        else:
            pytest.fail("Exhausted event did not reach the configured DLQ")
        assert received.body == item.model_dump_json().encode()
        assert processor.process.await_count == 3
        await received.ack()


async def test_superseded_delivery_exhaustion_and_confirmed_replay(
    defined_content_topology, sessions, isolated_search_index, broker_channel,
):
    import asyncio

    from sqlalchemy import func, select

    from crawler_content.application.persistence import ContentPersistence
    from crawler_content.application.processing import ContentProcessor
    from crawler_content.messaging.replay import replay_delivery
    from crawler_content.models import OutboxEvent, Page, ProcessedEvent
    from crawler_content.search.client import SearchClient
    from crawler_content.search.projection import SearchProjection

    from .test_persistence import page_event
    from .test_processing_recovery import extract

    exchanges, queues = defined_content_topology
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    body = event.model_dump_json().encode()
    message_id = str(uuid4())
    storage = SimpleNamespace(read=AsyncMock(return_value=b"<title>Retry page</title><p>body text</p>"))
    processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), extract, 50)
    original_index = search.index_document
    writes, release = asyncio.Queue(), asyncio.Queue()

    async def pause_after_write(page_id, version, document):
        await original_index(page_id, version, document)
        await writes.put((page_id, version))
        await asyncio.wait_for(release.get(), 10)

    search.index_document = pause_after_write
    await exchanges["crawler.topic"].publish(
        aio_pika.Message(body, message_id=message_id, delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
        "page.fetched",
    )
    delivery = await queues["page.fetched.content.queue"].get(timeout=5)
    task = asyncio.create_task(consumer_callback(processor, exchanges["crawler.dlx"], concurrency=1,
                                                  requeue_delay=0)(delivery))
    versions = []
    try:
        for attempt in range(3):
            page_id, version = await asyncio.wait_for(writes.get(), 10)
            versions.append(version)
            async with persistence.maintenance([page_id]) as session:
                page = await session.get(Page, page_id)
                page.title = f"revision {attempt}"
            await release.put(None)
        await asyncio.wait_for(task, 10)
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert versions == sorted(set(versions)) and len(versions) == 3
    pending = await persistence.load(event)
    assert pending.state == "indexing_pending" and pending.projection_version > versions[-1]
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id == event.event_id)) == 1
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
    dead = queues["page.fetched.content.dlq"]
    source = await dead.get(timeout=5)
    assert source.body == body and source.message_id == message_id
    assert source.delivery_mode == aio_pika.DeliveryMode.PERSISTENT

    async def unroutable(outbound, **kwargs):
        kwargs["routing_key"] = "missing-test-" + uuid4().hex
        return await broker_channel.default_exchange.publish(outbound, **kwargs)

    with pytest.raises(aio_pika.exceptions.DeliveryError):
        await replay_delivery(source, SimpleNamespace(publish=unroutable))
    await source.nack(requeue=True)
    source = await dead.get(timeout=5)
    assert source.redelivered and source.body == body

    async def lost_confirm(outbound, **kwargs):
        await broker_channel.default_exchange.publish(outbound, **kwargs)
        raise TimeoutError("simulated lost publisher confirmation")

    with pytest.raises(TimeoutError):
        await replay_delivery(source, SimpleNamespace(publish=lost_confirm))
    await source.nack(requeue=True)
    source = await dead.get(timeout=5)
    assert source.redelivered and source.message_id == message_id
    await replay_delivery(source, broker_channel.default_exchange)
    assert await dead.get(fail=False, timeout=5) is None
    search.index_document = original_index
    input_queue, dead_exchange = queues["page.fetched.content.queue"], exchanges["crawler.dlx"]
    restarted_connection = None
    try:
        if os.environ.get("CONTENT_TEST_BROKER_CONTAINER"):
            restarted_connection = await restart_disposable_broker(os.environ["CONTENT_TEST_RABBITMQ_URL"])
            channel = await restarted_connection.channel(publisher_confirms=True, on_return_raises=True)
            input_queue = await channel.get_queue("page.fetched.content.queue", ensure=True)
            dead_exchange = await channel.get_exchange("crawler.dlx", ensure=True)
        for _ in range(2):
            replayed = await input_queue.get(timeout=5)
            assert (replayed.body, replayed.message_id, replayed.delivery_mode) == (
                body, message_id, aio_pika.DeliveryMode.PERSISTENT,
            )
            assert type(event).from_message_json(replayed.body).event_id == event.event_id
            await consumer_callback(processor, dead_exchange, concurrency=1, requeue_delay=0)(replayed)
    finally:
        if restarted_connection is not None:
            await restarted_connection.close()
    assert storage.read.await_count == 1
    latest = await persistence.load(event)
    assert latest.state == "indexed" and latest.projection_version == pending.projection_version
    result = await client.get(index=index, id=str(latest.page_id))
    assert result["_version"] == latest.projection_version
    async with sessions() as session:
        routes = (await session.scalars(select(OutboxEvent.routing_key).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id)))).all()
        assert sorted(routes) == ["links.extracted", "page.processed"]


async def test_exhausted_real_page_requeues_when_dlq_confirm_is_lost(
    defined_content_topology, sessions, isolated_search_index,
):
    from sqlalchemy import func, select

    from crawler_content.application.persistence import ContentPersistence
    from crawler_content.application.processing import ContentProcessor
    from crawler_content.domain.types import KeywordScore
    from crawler_content.models import OutboxEvent, Page
    from crawler_content.search.client import SearchClient
    from crawler_content.search.projection import SearchProjection

    from .test_persistence import extracted, page_event

    exchanges, queues = defined_content_topology
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    await persistence.prepare(event, extracted(), (KeywordScore("dlqretry", 1.0),))
    original_index = search.index_document
    versions = []

    async def supersede(page_id, version, document):
        await original_index(page_id, version, document)
        versions.append(version)
        async with persistence.maintenance([page_id]) as session:
            row = await session.get(Page, page_id)
            row.title = f"changed {len(versions)}"

    search.index_document = supersede
    processor = ContentProcessor(persistence, AsyncMock(), SearchProjection(persistence, search), AsyncMock(), 50)
    body = event.model_dump_json().encode()
    await exchanges["crawler.topic"].publish(aio_pika.Message(body), "page.fetched")
    input_queue = queues["page.fetched.content.queue"]
    delivery = await input_queue.get(timeout=5)
    dead_exchange = SimpleNamespace(publish=AsyncMock(side_effect=TimeoutError("lost confirm")))
    await consumer_callback(processor, dead_exchange, concurrency=1, requeue_delay=0)(delivery)
    redelivery = await input_queue.get(timeout=5)
    assert redelivery.redelivered and redelivery.body == body
    await redelivery.ack()
    assert len(versions) == 3 and versions == sorted(set(versions))
    pending = await persistence.load(event)
    assert pending.state == "indexing_pending" and pending.projection_version > versions[-1]
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0


async def test_confirmed_replay_survives_isolated_broker_restart(defined_content_topology, broker_channel):
    import asyncio
    from urllib.parse import urlparse

    from crawler_content.messaging.replay import replay_one

    from .test_persistence import page_event

    container = os.environ.get("CONTENT_TEST_BROKER_CONTAINER")
    endpoint = os.environ["CONTENT_TEST_RABBITMQ_URL"]
    if container is None:
        pytest.skip("Broker restart requires an explicitly named disposable container")
    assert container == "content-pv1-rabbit-test"
    parsed = urlparse(endpoint)
    assert parsed.hostname == "127.0.0.1" and parsed.port == 15673
    event = page_event()
    body, message_id = event.model_dump_json().encode(), str(uuid4())
    await broker_channel.default_exchange.publish(
        aio_pika.Message(body, message_id=message_id, delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
        routing_key="page.fetched.content.dlq", mandatory=True,
    )
    assert await replay_one(endpoint)
    restart = await asyncio.create_subprocess_exec(
        "docker", "restart", container, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await asyncio.wait_for(restart.communicate(), 40)
    assert restart.returncode == 0, (stdout, stderr)

    async def reconnect():
        while True:
            try:
                return await asyncio.wait_for(aio_pika.connect_robust(endpoint, fail_fast=True), 3)
            except (OSError, ConnectionError, TimeoutError):
                await asyncio.sleep(0.2)

    connection = await asyncio.wait_for(reconnect(), 40)
    try:
        channel = await connection.channel()
        queue = await channel.get_queue("page.fetched.content.queue", ensure=True)
        delivery = await queue.get(timeout=5)
        assert (delivery.body, delivery.message_id, delivery.delivery_mode) == (
            body, message_id, aio_pika.DeliveryMode.PERSISTENT,
        )
        assert type(event).from_message_json(delivery.body).event_id == event.event_id
        await delivery.ack()
    finally:
        await connection.close()


async def test_duplicate_input_delivery_creates_one_output_pair(defined_content_topology, sessions):
    import asyncio

    from sqlalchemy import select

    from crawler_content.application.persistence import ContentPersistence
    from crawler_content.application.processing import ContentProcessor
    from crawler_content.domain.types import ProjectionToken
    from crawler_content.messaging.subscriptions import open_subscription
    from crawler_content.models import OutboxEvent

    from .test_persistence import extracted, page_event

    exchanges, _ = defined_content_topology
    item = page_event()
    storage = SimpleNamespace(read=AsyncMock(return_value=b"html"))
    projection = AsyncMock()
    projection.upsert.side_effect = lambda page: ProjectionToken(
        page.page_id, page.fetch_attempt, page.projection_version,
    )
    processor = ContentProcessor(ContentPersistence(sessions), storage, projection,
                                 AsyncMock(return_value=extracted()), 50)
    original = processor.process
    processor.process = AsyncMock(wraps=original)
    async with open_subscription(os.environ["CONTENT_TEST_RABBITMQ_URL"], processor,
                                 prefetch_count=1, concurrency=1):
        for _ in range(2):
            await exchanges["crawler.topic"].publish(aio_pika.Message(item.model_dump_json().encode()), "page.fetched")
        for _ in range(100):
            async with sessions() as session:
                outputs = (await session.scalars(select(OutboxEvent).where(
                    OutboxEvent.payload["url_id"].astext == str(item.url_id)))).all()
            if processor.process.await_count == 2 and len(outputs) == 2:
                break
            await asyncio.sleep(0.05)
        else:
            pytest.fail("Duplicate deliveries did not converge")
        assert sorted(row.routing_key for row in outputs) == ["links.extracted", "page.processed"]
        assert storage.read.await_count == 1


async def test_ac9_replayed_delivery_preserves_corrected_identity_and_effects(
    defined_content_topology, sessions, isolated_search_index,
):
    from sqlalchemy import select, text

    from crawler_content.application.persistence import ContentPersistence
    from crawler_content.application.processing import ContentProcessor
    from crawler_content.domain.types import ExtractedPage
    from crawler_content.models import (
        Keyword,
        OutboxEvent,
        Page,
        PageKeyword,
        ProcessedEvent,
    )
    from crawler_content.search.client import SearchClient
    from crawler_content.search.projection import SearchProjection

    from .test_persistence import page_event

    exchanges, queues = defined_content_topology
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    persistence = ContentPersistence(sessions)
    event = page_event()
    body, message_id = event.model_dump_json().encode(), str(uuid4())
    storage = SimpleNamespace(read=AsyncMock(return_value=b"original body"))
    parsed = ExtractedPage(title="alpha", text="beta", canonical_url=None, links=(),
                           title_truncated=False, text_truncated=False, links_truncated=False)
    extractor = AsyncMock(return_value=parsed)
    processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), extractor, 50)
    queue = queues["page.fetched.content.queue"]

    async def deliver():
        await exchanges["crawler.topic"].publish(
            aio_pika.Message(body, message_id=message_id, delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
            routing_key="page.fetched", mandatory=True,
        )
        delivery = await queue.get(timeout=5)
        assert delivery.body == body and delivery.message_id == message_id
        assert type(event).from_message_json(delivery.body).event_id == event.event_id
        await consumer_callback(processor, exchanges["crawler.dlx"], concurrency=1, requeue_delay=0)(delivery)
        assert await queue.get(fail=False, timeout=5) is None

    async def effects():
        async with sessions() as session:
            ledger = (await session.execute(select(
                ProcessedEvent.id, ProcessedEvent.event_id, ProcessedEvent.received_event,
            ).where(ProcessedEvent.event_id == event.event_id))).all()
            outbox = (await session.execute(select(
                OutboxEvent.event_id, OutboxEvent.routing_key, OutboxEvent.payload,
            ).where(OutboxEvent.payload["url_id"].astext == str(event.url_id)).order_by(
                OutboxEvent.routing_key))).all()
            return ledger, outbox

    await deliver()
    original = await persistence.load(event)
    assert original.state == "indexed" and len(original.keywords) == 2
    before = await effects()
    assert len(before[0]) == 1 and before[0][0].event_id == event.event_id
    assert [row.routing_key for row in before[1]] == ["links.extracted", "page.processed"]

    async with persistence.maintenance([original.page_id]) as session:
        page = await session.get(Page, original.page_id)
        page.title = "Corrected title"
        keyword_ids = dict((await session.execute(
            select(Keyword.normalized_term, Keyword.id).join(PageKeyword).where(
                PageKeyword.page_id == original.page_id)
        )).all())
        first, second = (item.term for item in original.keywords)
        await session.execute(text("""
            SELECT public.replace_page_keywords(:page, CAST(:ids AS uuid[]), CAST(:scores AS double precision[]))
        """), {"page": original.page_id, "ids": [keyword_ids[first], keyword_ids[second]], "scores": [0.1, 0.9]})

    corrected = await persistence.load(event)
    assert corrected.title == "Corrected title"
    assert [item.term for item in corrected.keywords] == [second, first]
    assert corrected.projection_version > original.projection_version
    assert (corrected.page_id, corrected.url_id, corrected.crawl_id, corrected.fetch_attempt,
            corrected.source_event_id, corrected.url, corrected.http_status, corrected.content_type,
            corrected.content_ref, corrected.fetched_at) == (
        original.page_id, original.url_id, original.crawl_id, original.fetch_attempt,
        original.source_event_id, original.url, original.http_status, original.content_type,
        original.content_ref, original.fetched_at,
    )
    await deliver()
    assert await persistence.load(event) == corrected
    assert await effects() == before
    assert storage.read.await_count == 1 and extractor.await_count == 1


async def test_dlq_replay_after_lost_ack_preserves_message_id(broker_channel):
    channel = broker_channel
    exchange = await channel.declare_exchange("content-test-" + uuid4().hex, aio_pika.ExchangeType.TOPIC,
                                              auto_delete=True)
    dead = await channel.declare_queue(exclusive=True, auto_delete=True)
    await dead.bind(exchange, routing_key=CONSUMER_NAME)
    body = b"invalid-json"
    first = SimpleNamespace(body=body, message_id="original-stable-id", ack=AsyncMock(side_effect=ConnectionError()),
                            nack=AsyncMock())
    second = SimpleNamespace(body=body, message_id="original-stable-id", ack=AsyncMock(), nack=AsyncMock())
    callback = consumer_callback(SimpleNamespace(process=AsyncMock()), exchange, concurrency=1, requeue_delay=0)
    with pytest.raises(ConnectionError):
        await callback(first)
    await callback(second)
    first_copy, second_copy = await dead.get(timeout=3), await dead.get(timeout=3)
    assert first_copy.message_id == second_copy.message_id == "original-stable-id"
    assert first_copy.body == second_copy.body == body
    await first_copy.ack()
    await second_copy.ack()

async def test_broker_side_cancel_unhealthy_until_transport_recovers(defined_content_topology, broker_channel):
    import asyncio

    from crawler_content.application.processing import ProcessingResult
    from crawler_content.messaging.subscriptions import (
        ConsumerSubscriptions,
        open_subscription,
    )

    from .test_persistence import page_event

    exchanges, queues = defined_content_topology
    calls = asyncio.Queue()
    async def process(item):
        await calls.put(item)
        return ProcessingResult.COMPLETED
    async with open_subscription(os.environ["CONTENT_TEST_RABBITMQ_URL"], SimpleNamespace(process=process),
                                 prefetch_count=1, concurrency=1) as subscription:
        monitor = ConsumerSubscriptions(subscription.channel, subscription.consumer_tag)
        before = await monitor.get_ready_channel()
        assert monitor.is_registered(before)
        assert subscription.consumer_tag in before.consumers
        await queues["page.fetched.content.queue"].delete(if_unused=False, if_empty=False)
        for _ in range(100):
            if not monitor.is_registered(before):
                break
            await asyncio.sleep(0.02)
        else:
            pytest.fail("Broker did not cancel the consumer")
        assert subscription.consumer_tag not in before.consumers
        assert not before.is_closed
        restored = await broker_channel.declare_queue(
            "page.fetched.content.queue", durable=True,
            arguments={"x-dead-letter-exchange": "crawler.dlx", "x-dead-letter-routing-key": "page.fetched.content"})
        await restored.bind(exchanges["crawler.topic"], routing_key="page.fetched")
        await asyncio.sleep(0.2)
        assert not monitor.is_registered(before)
        stop = asyncio.Event()
        task = asyncio.create_task(monitor.run(stop, 0.02))
        try:
            for _ in range(100):
                if monitor.health.consecutive_failures:
                    break
                await asyncio.sleep(0.02)
            else:
                pytest.fail("Monitor failed to detect the missing consumer")
            assert not monitor.health.healthy
            assert not monitor.is_registered(before)
            # Simulate a transport failure; aio-pika 9.6.2 restores consumers on reconnect.
            await subscription.connection.transport.connection.close()
            for _ in range(400):
                if monitor.health.healthy:
                    break
                await asyncio.sleep(0.02)
            else:
                pytest.fail("Monitor did not observe the transport recovery")
            after = await monitor.get_ready_channel()
            assert monitor.is_registered(after)
            assert after is not before
            assert after is await subscription.channel.get_underlay_channel()
            assert subscription.consumer_tag in after.consumers
            item = page_event()
            await exchanges["crawler.topic"].publish(aio_pika.Message(item.model_dump_json().encode()), "page.fetched")
            assert await asyncio.wait_for(calls.get(), 5) == item
        finally:
            stop.set()
            await asyncio.wait_for(task, 5)


async def test_closed_dlq_channel_preserves_original_delivery(defined_content_topology):
    import asyncio

    from crawler_content.messaging.subscriptions import open_subscription

    exchanges, queues = defined_content_topology
    async with open_subscription(os.environ["CONTENT_TEST_RABBITMQ_URL"], SimpleNamespace(process=AsyncMock()),
                                 prefetch_count=1, concurrency=1) as subscription:
        assert subscription.channel is not subscription.publisher_channel
        await subscription.publisher_channel.close()
        await exchanges["crawler.topic"].publish(aio_pika.Message(b"invalid-channel-test"), "page.fetched")
        await asyncio.sleep(1.2)
        underlay = await subscription.channel.get_underlay_channel()
        assert not underlay.is_closed
        await underlay.basic_cancel(consumer_tag=subscription.consumer_tag)
        for _ in range(100):
            recovered = await queues["page.fetched.content.queue"].get(fail=False)
            if recovered:
                break
            await asyncio.sleep(0.05)
        else:
            pytest.fail("Original delivery was not requeued after DLQ channel failure")
        assert recovered.body == b"invalid-channel-test"
        assert recovered.redelivered
        await recovered.ack()


