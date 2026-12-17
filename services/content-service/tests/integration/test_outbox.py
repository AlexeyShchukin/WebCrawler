"""Transactional outbox behavior with isolated PostgreSQL and RabbitMQ."""
import asyncio
import os
from uuid import uuid4

import aio_pika
import pytest
import pytest_asyncio
from aio_pika.exceptions import DeliveryError
from sqlalchemy import delete, update
from sqlalchemy import event as sqlalchemy_event

from crawler_content.messaging.outbox import OutboxPublisher
from crawler_content.models import OutboxEvent
from crawler_content.models.base import utc_now

from . import test_broker_delivery, test_persistence

sessions = test_persistence.sessions
broker_channel = test_broker_delivery.broker_channel
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture(autouse=True)
async def clean_test_outbox(sessions):
    # sessions points to the disposable content_test_<uuid> database only.
    async with sessions() as session, session.begin():
        await session.execute(delete(OutboxEvent))


async def add_event(sessions, exchange_name, routing_key="test.event"):
    event_id = uuid4()
    async with sessions() as session, session.begin():
        session.add(OutboxEvent(event_id=event_id, exchange_name=exchange_name, routing_key=routing_key,
                                payload={"event_id": str(event_id)}, created_at=utc_now(), publish_attempts=0))
    return event_id


async def setup_broker(channel, bind=True):
    name = "content-test-" + uuid4().hex
    exchange = await channel.declare_exchange(name, aio_pika.ExchangeType.TOPIC, auto_delete=True)
    queue = await channel.declare_queue(exclusive=True, auto_delete=True)
    if bind:
        await queue.bind(exchange, routing_key="test.event")
    return name, exchange, queue


async def test_confirmed_publication_and_parallel_publishers(sessions, broker_channel):
    name, exchange, queue = await setup_broker(broker_channel)
    event_id = await add_event(sessions, name)
    publishers = [OutboxPublisher(sessions, {name: exchange}) for _ in range(2)]
    results = await asyncio.gather(*(publisher.publish_pending_once() for publisher in publishers))
    assert sorted(results) == [False, True]
    message = await queue.get(timeout=3)
    assert message.message_id == str(event_id)
    assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
    await message.ack()
    assert await queue.get(timeout=3, fail=False) is None
    async with sessions() as session:
        row = await session.get(OutboxEvent, event_id)
        assert row.published_at is not None and row.publish_attempts == 1


async def test_unroutable_publication_remains_pending_and_can_recover(sessions, broker_channel):
    name, exchange, queue = await setup_broker(broker_channel, bind=False)
    event_id = await add_event(sessions, name)
    publisher = OutboxPublisher(sessions, {name: exchange})
    with pytest.raises(DeliveryError):
        await publisher.publish_pending_once()
    async with sessions() as session:
        row = await session.get(OutboxEvent, event_id)
        assert row.published_at is None and row.publish_attempts == 1
        assert row.last_publish_error
    await queue.bind(exchange, routing_key="test.event")
    async with sessions() as session, session.begin():
        await session.execute(update(OutboxEvent).where(OutboxEvent.event_id == event_id).values(next_attempt_at=utc_now()))
    assert await publisher.publish_pending_once()
    message = await queue.get(timeout=3)
    assert message.message_id == str(event_id)
    await message.ack()
    async with sessions() as session:
        row = await session.get(OutboxEvent, event_id)
        assert row.published_at is not None and row.publish_attempts == 2
        assert row.last_publish_error is None


async def test_commit_error_after_confirm_republishes_same_id(sessions, broker_channel):
    name, exchange, queue = await setup_broker(broker_channel)
    event_id = await add_event(sessions, name)
    publisher = OutboxPublisher(sessions, {name: exchange})
    engine = sessions.kw["bind"].sync_engine
    def fail_update(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("UPDATE OUTBOX_EVENTS"):
            raise RuntimeError("injected commit failure")
    sqlalchemy_event.listen(engine, "before_cursor_execute", fail_update)
    try:
        with pytest.raises(RuntimeError, match="injected commit failure"):
            await publisher.publish_pending_once()
    finally:
        sqlalchemy_event.remove(engine, "before_cursor_execute", fail_update)
    async with sessions() as session:
        row = await session.get(OutboxEvent, event_id)
        assert row.published_at is None
    assert await publisher.publish_pending_once()
    first, second = await queue.get(timeout=3), await queue.get(timeout=3)
    assert first.message_id == second.message_id == str(event_id)
    assert first.body == second.body
    await first.ack()
    await second.ack()


async def test_cancel_after_confirmation_and_restart_preserves_event_identity(sessions, broker_channel):
    name, exchange, queue = await setup_broker(broker_channel)
    event_id = await add_event(sessions, name)
    confirmed = asyncio.Event()
    async def interrupted_publish(*args, **kwargs):
        result = await exchange.publish(*args, **kwargs)
        confirmed.set()
        await asyncio.Event().wait()
        return result
    from types import SimpleNamespace
    publisher = OutboxPublisher(sessions, {name: SimpleNamespace(publish=interrupted_publish)})
    task = asyncio.create_task(publisher.publish_pending_once())
    await asyncio.wait_for(confirmed.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    async with sessions() as session:
        row = await session.get(OutboxEvent, event_id)
        assert row.published_at is None
        assert row.publish_attempts == 0 and row.next_attempt_at is None
    assert await OutboxPublisher(sessions, {name: exchange}).publish_pending_once()
    first, second = await queue.get(timeout=3), await queue.get(timeout=3)
    assert first.message_id == second.message_id == str(event_id)
    assert first.body == second.body
    await first.ack()
    await second.ack()


async def test_stopped_publisher_resumes_pending_event(sessions, broker_channel):
    name, exchange, queue = await setup_broker(broker_channel)
    event_id = await add_event(sessions, name)
    publisher = OutboxPublisher(sessions, {name: exchange})
    stop = asyncio.Event()
    stop.set()
    await publisher.run(stop, 0.01)
    async with sessions() as session:
        assert (await session.get(OutboxEvent, event_id)).published_at is None
    assert await queue.get(fail=False) is None
    assert await publisher.publish_pending_once()
    item = await queue.get(timeout=3)
    assert item.message_id == str(event_id)
    await item.ack()


async def test_failed_route_is_deferred_and_does_not_block_following_event(sessions, broker_channel):
    name, exchange, queue = await setup_broker(broker_channel)
    bad = await add_event(sessions, name, routing_key="unbound")
    good = await add_event(sessions, name)
    publisher = OutboxPublisher(sessions, {name: exchange})
    with pytest.raises(DeliveryError):
        await publisher.publish_pending_once()
    async with sessions() as session:
        row = await session.get(OutboxEvent, bad)
        assert row.published_at is None and row.next_attempt_at > utc_now()
    assert await publisher.publish_pending_once()
    delivered = await queue.get(timeout=3)
    assert delivered.message_id == str(good)
    await delivered.ack()
    assert await publisher.publish_pending_once() is False
    await queue.bind(exchange, routing_key="unbound")
    async with sessions() as session, session.begin():
        await session.execute(update(OutboxEvent).where(OutboxEvent.event_id == bad).values(next_attempt_at=utc_now()))
    assert await publisher.publish_pending_once()
    delivered = await queue.get(timeout=3)
    assert delivered.message_id == str(bad)
    await delivered.ack()


async def test_worker_publishes_following_event_before_unroutable_event_is_repaired(sessions, broker_channel):
    name, exchange, queue = await setup_broker(broker_channel)
    bad = await add_event(sessions, name, routing_key="unbound")
    good = await add_event(sessions, name)
    publisher = OutboxPublisher(sessions, {name: exchange})
    stop = asyncio.Event()
    task = asyncio.create_task(publisher.run(stop, 1.0))
    try:
        async with queue.iterator() as deliveries:
            message = await asyncio.wait_for(anext(deliveries), 10)
            assert message.message_id == str(good)
            assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
            await message.ack()
            async with sessions() as session:
                row = await session.get(OutboxEvent, bad)
                assert row.publish_attempts >= 1
                assert row.published_at is None and row.next_attempt_at is not None
                assert row.last_publish_error
            await queue.bind(exchange, routing_key="unbound")
            message = await asyncio.wait_for(anext(deliveries), 40)
            assert message.message_id == str(bad)
            await message.ack()
        async def confirmed():
            while True:
                async with sessions() as session:
                    rows = [await session.get(OutboxEvent, event_id) for event_id in (bad, good)]
                    if all(row.published_at is not None and row.last_publish_error is None for row in rows):
                        return
                await asyncio.sleep(0.05)

        await asyncio.wait_for(confirmed(), 5)
    finally:
        stop.set()
        await asyncio.wait_for(task, 10)


async def test_worker_waits_for_deferred_event_instead_of_spinning(sessions, broker_channel):
    name, exchange, _ = await setup_broker(broker_channel, bind=False)
    event_id = await add_event(sessions, name)
    publisher = OutboxPublisher(sessions, {name: exchange})
    stop = asyncio.Event()
    task = asyncio.create_task(publisher.run(stop, 1.0))
    try:
        await asyncio.sleep(2.5)
        async with sessions() as session:
            row = await session.get(OutboxEvent, event_id)
            assert 1 <= row.publish_attempts <= 3
            assert row.published_at is None and row.failed_at is None
            assert row.next_attempt_at is not None
    finally:
        stop.set()
        await asyncio.wait_for(task, 10)


async def test_worker_recovers_after_real_broker_interruption(sessions):
    container = os.environ.get("CONTENT_TEST_BROKER_CONTAINER")
    if container != "content-pv1-rabbit-test" or os.environ.get("CONTENT_TEST_DISPOSABLE_BROKER") != "1":
        pytest.skip("Requires the explicitly identified disposable broker")
    connection = await aio_pika.connect_robust(os.environ["CONTENT_TEST_RABBITMQ_URL"])
    channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
    name = "content-outbox-recovery-" + uuid4().hex
    exchange = await channel.declare_exchange(name, aio_pika.ExchangeType.TOPIC, durable=True)
    queue = await channel.declare_queue(name, durable=True)
    await queue.bind(exchange, routing_key="test.event")
    publisher = OutboxPublisher(sessions, {name: exchange})
    stop = asyncio.Event()
    task = None
    broker_stopped = False

    async def docker(action):
        process = await asyncio.create_subprocess_exec(
            "docker", action, container, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE,
        )
        _, error = await asyncio.wait_for(process.communicate(), 40)
        assert process.returncode == 0, error.decode(errors="replace")

    try:
        await docker("stop")
        broker_stopped = True
        event_id = await add_event(sessions, name)
        task = asyncio.create_task(publisher.run(stop, 1.0))

        async def failed_attempt():
            while True:
                async with sessions() as session:
                    row = await session.get(OutboxEvent, event_id)
                    if row.publish_attempts and not publisher.health.healthy:
                        assert row.published_at is None and row.next_attempt_at is not None
                        return
                await asyncio.sleep(0.1)

        await asyncio.wait_for(failed_attempt(), 20)
        await docker("start")
        broker_stopped = False
        await asyncio.wait_for(connection.ready(), 40)
        await asyncio.wait_for(channel.ready(), 40)
        async def confirmed():
            while True:
                async with sessions() as session:
                    row = await session.get(OutboxEvent, event_id)
                    if row.published_at is not None and publisher.health.healthy:
                        return
                await asyncio.sleep(0.1)
        await asyncio.wait_for(confirmed(), 40)
        message = await queue.get(timeout=10)
        assert message.message_id == str(event_id)
        assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
        await message.ack()
    finally:
        if broker_stopped:
            await docker("start")
            await asyncio.wait_for(connection.ready(), 40)
        stop.set()
        if task is not None:
            await asyncio.wait_for(task, 15)
        try:
            await queue.delete()
            await exchange.delete()
        finally:
            await connection.close()


async def test_unknown_exchange_is_terminal_and_does_not_block_other_rows(sessions, broker_channel):
    name, exchange, queue = await setup_broker(broker_channel)
    bad = await add_event(sessions, "unknown-exchange")
    good = await add_event(sessions, name)
    publisher = OutboxPublisher(sessions, {name: exchange})
    assert await publisher.publish_pending_once()
    async with sessions() as session:
        row = await session.get(OutboxEvent, bad)
        assert row.failed_at is not None and row.published_at is None
        assert row.last_publish_error == "KeyError"
    assert await publisher.publish_pending_once()
    delivered = await queue.get(timeout=3)
    assert delivered.message_id == str(good)
    await delivered.ack()


async def test_transport_interruption_commits_retry_using_database_clock(sessions, monkeypatch):
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from sqlalchemy import func, select

    event_id = await add_event(sessions, "interrupted")
    monkeypatch.setattr("crawler_content.messaging.outbox.utc_now", lambda: datetime(2099, 1, 1, tzinfo=UTC))
    async def interrupted(*args, **kwargs):
        await asyncio.sleep(1.1)
        raise asyncio.CancelledError()
    exchange = SimpleNamespace(publish=AsyncMock(side_effect=interrupted))
    with pytest.raises(ConnectionError):
        await OutboxPublisher(sessions, {"interrupted": exchange}).publish_pending_once()
    async with sessions() as session:
        row = await session.get(OutboxEvent, event_id)
        db_now = await session.scalar(select(func.now()))
        assert row.published_at is None and row.failed_at is None
        assert row.publish_attempts == 1 and row.last_publish_error == "ConnectionError"
        assert 0 < (row.next_attempt_at - db_now).total_seconds() <= 2


@pytest.mark.parametrize("error", [ValueError("transport"), TypeError("transport")])
async def test_transport_value_errors_are_not_terminal(sessions, error):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    event_id = await add_event(sessions, "test")
    exchange = SimpleNamespace(publish=AsyncMock(side_effect=error))
    with pytest.raises(type(error)):
        await OutboxPublisher(sessions, {"test": exchange}).publish_pending_once()
    async with sessions() as session:
        row = await session.get(OutboxEvent, event_id)
        assert row.failed_at is None and row.next_attempt_at is not None
        assert row.last_publish_error == type(error).__name__



async def test_internal_exchange_is_terminal_configuration_failure(sessions):
    from aio_pika.exchange import Exchange

    event_id = await add_event(sessions, "internal")
    exchange = Exchange(channel=None, name="internal", internal=True)
    assert await OutboxPublisher(sessions, {"internal": exchange}).publish_pending_once()
    async with sessions() as session:
        row = await session.get(OutboxEvent, event_id)
        assert row.failed_at is not None and row.published_at is None
        assert row.next_attempt_at is None and row.last_publish_error == "ValueError"

