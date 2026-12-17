"""Outbox publication and worker behavior."""
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aio_pika import DeliveryMode
from pamqp.commands import Basic

from crawler_content.messaging.outbox import OutboxPublisher


def store(row):
    @asynccontextmanager
    async def factory():
        class Session:
            scalar = AsyncMock(return_value=row)
            @asynccontextmanager
            async def begin(self):
                yield
        yield Session()
    return factory


def entry():
    event_id = uuid4()
    return SimpleNamespace(event_id=event_id, exchange_name="crawler.topic", routing_key="page.processed",
                           payload={"event_id": str(event_id)}, publish_attempts=0,
                           published_at=None, last_publish_error=None)


@pytest.mark.asyncio
async def test_confirmed_publication_marks_event_and_uses_stable_identity():
    row = entry()
    exchange = SimpleNamespace(publish=AsyncMock(return_value=Basic.Ack(delivery_tag=1)))
    publisher = OutboxPublisher(store(row), {"crawler.topic": exchange})
    assert await publisher.publish_pending_once() is True
    sent = exchange.publish.await_args
    assert sent.args[0].message_id == str(row.event_id)
    assert sent.args[0].delivery_mode == DeliveryMode.PERSISTENT
    assert sent.kwargs == {"routing_key": row.routing_key, "mandatory": True, "timeout": 5.0}
    assert row.published_at is not None and row.publish_attempts == 1
    assert row.last_publish_error is None


@pytest.mark.asyncio
@pytest.mark.parametrize("result", [None, Basic.Nack(delivery_tag=1)])
async def test_unconfirmed_publication_remains_pending_with_sanitized_diagnostic(result):
    row = entry()
    exchange = SimpleNamespace(publish=AsyncMock(return_value=result))
    with pytest.raises(ConnectionError):
        await OutboxPublisher(store(row), {"crawler.topic": exchange}).publish_pending_once()
    assert row.published_at is None
    assert row.publish_attempts == 1 and row.last_publish_error


@pytest.mark.asyncio
async def test_broker_exception_diagnostic_does_not_leak_sensitive_details():
    row = entry()
    exchange = SimpleNamespace(publish=AsyncMock(side_effect=ConnectionError("secret https://private")))
    with pytest.raises(ConnectionError):
        await OutboxPublisher(store(row), {"crawler.topic": exchange}).publish_pending_once()
    assert "secret" not in row.last_publish_error and "private" not in row.last_publish_error


@pytest.mark.asyncio
async def test_transport_cancellation_is_distinct_from_task_cancellation():
    row = entry()
    exchange = SimpleNamespace(publish=AsyncMock(side_effect=asyncio.CancelledError()))
    with pytest.raises(ConnectionError):
        await OutboxPublisher(store(row), {"crawler.topic": exchange}).publish_pending_once()
    assert row.published_at is None


@pytest.mark.asyncio
async def test_empty_outbox_returns_false():
    assert await OutboxPublisher(store(None), {}).publish_pending_once() is False

@pytest.mark.asyncio
async def test_worker_retries_transient_failures_with_bounded_backoff(monkeypatch):
    from crawler_content.workers.runner import WorkerHealth, run_worker

    stop = asyncio.Event()
    health = WorkerHealth()
    delays = []
    calls = 0
    async def operation():
        nonlocal calls
        calls += 1
        if calls <= 6:
            raise ConnectionError("unavailable")
        stop.set()
        return True
    async def wait_for(awaitable, timeout):
        awaitable.close()
        delays.append(timeout)
        raise TimeoutError
    monkeypatch.setattr("crawler_content.workers.runner.asyncio.wait_for", wait_for)
    await run_worker(operation, stop, 1, health)
    assert delays == [2, 4, 8, 16, 30, 30]
    assert health.healthy and health.consecutive_failures == 0


@pytest.mark.asyncio
async def test_explicit_cancellation_does_not_become_retryable():
    row = entry()
    started = asyncio.Event()
    async def publish(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()
    publisher = OutboxPublisher(store(row), {"crawler.topic": SimpleNamespace(publish=publish)})
    task = asyncio.create_task(publisher.publish_pending_once())
    await asyncio.wait_for(started.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert row.published_at is None

@pytest.mark.asyncio
async def test_retry_backoff_increases_and_is_bounded(monkeypatch):
    from datetime import timedelta

    row = entry()
    exchange = SimpleNamespace(publish=AsyncMock(side_effect=TimeoutError()))
    publisher = OutboxPublisher(store(row), {"crawler.topic": exchange})
    for attempt, seconds in enumerate((1, 2, 4, 8, 16, 30, 30), start=1):
        with pytest.raises(TimeoutError):
            await publisher.publish_pending_once()
        assert row.publish_attempts == attempt
        assert row.next_attempt_at.right.value == timedelta(seconds=seconds)
        assert row.published_at is None

