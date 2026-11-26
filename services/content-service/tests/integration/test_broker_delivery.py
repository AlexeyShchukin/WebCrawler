"""Confirmed Content DLQ handoff against an explicitly configured test broker."""
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import aio_pika
import pytest
import pytest_asyncio

from crawler_content.messaging.consumer import CONSUMER_NAME, consumer_callback

from . import test_persistence

sessions = test_persistence.sessions
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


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

async def test_duplicate_input_delivery_creates_one_output_pair(defined_content_topology, sessions):
    import asyncio

    from sqlalchemy import select

    from crawler_content.application.persistence import ContentPersistence
    from crawler_content.application.processing import ContentProcessor
    from crawler_content.messaging.subscriptions import open_subscription
    from crawler_content.models import OutboxEvent

    from .test_persistence import extracted, page_event

    exchanges, _ = defined_content_topology
    item = page_event()
    storage = SimpleNamespace(read=AsyncMock(return_value=b"html"))
    processor = ContentProcessor(ContentPersistence(sessions), storage, AsyncMock(),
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


