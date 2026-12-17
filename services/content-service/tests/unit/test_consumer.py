"""Content input subscription and manual settlement."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from crawler_contracts import PageFetchedEvent

from crawler_content.application.processing import ProcessingResult
from crawler_content.messaging.consumer import consumer_callback
from crawler_content.messaging.subscriptions import open_subscription


def event():
    return PageFetchedEvent(crawl_id=uuid4(), url_id=uuid4(), fetch_attempt=1,
                            final_url="https://example.test/", http_status=200,
                            content_type="text/html", content_ref="key")


def message(body):
    return SimpleNamespace(body=body, message_id=None, ack=AsyncMock(), nack=AsyncMock())


@pytest.mark.asyncio
@pytest.mark.parametrize("result", [ProcessingResult.COMPLETED, ProcessingResult.IGNORED])
async def test_ack_only_after_processing_returns(result):
    pending = asyncio.Event()
    release = asyncio.Event()
    processor = SimpleNamespace(process=AsyncMock())
    async def process(item):
        pending.set()
        await release.wait()
        return result
    processor.process.side_effect = process
    item = event()
    delivery = message(item.model_dump_json().encode())
    task = asyncio.create_task(consumer_callback(processor, concurrency=1)(delivery))
    await asyncio.wait_for(pending.wait(), 2)
    delivery.ack.assert_not_awaited()
    release.set()
    await task
    processor.process.assert_awaited_once_with(item)
    delivery.ack.assert_awaited_once()
    delivery.nack.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [b"{}", b'{"a":1,"a":2}', b"x" * 65537], ids=["missing", "duplicate", "oversized"])
async def test_invalid_input_is_not_acknowledged(body):
    processor = SimpleNamespace(process=AsyncMock())
    delivery = message(body)
    await consumer_callback(processor, concurrency=1, requeue_delay=0)(delivery)
    processor.process.assert_not_awaited()
    delivery.ack.assert_not_awaited()
    delivery.nack.assert_awaited_once_with(requeue=True)


@pytest.mark.asyncio
async def test_final_failure_not_acknowledged_before_confirmed_dlq():
    processor = SimpleNamespace(process=AsyncMock(return_value=ProcessingResult.FINAL_FAILED))
    delivery = message(event().model_dump_json().encode())
    await consumer_callback(processor, concurrency=1, requeue_delay=0)(delivery)
    delivery.ack.assert_not_awaited()
    delivery.nack.assert_awaited_once_with(requeue=True)


@pytest.mark.asyncio
async def test_subscription_uses_existing_queue_and_manual_ack(monkeypatch):
    queue = SimpleNamespace(consume=AsyncMock(return_value="tag"))
    channel = SimpleNamespace(set_qos=AsyncMock(), get_exchange=AsyncMock(), get_queue=AsyncMock(return_value=queue))
    connection = SimpleNamespace(channel=AsyncMock(return_value=channel), close=AsyncMock())
    connect = AsyncMock(return_value=connection)
    monkeypatch.setattr("crawler_content.messaging.subscriptions.connect_robust", connect)
    processor = SimpleNamespace(process=AsyncMock())
    async with open_subscription("amqp://test", processor, prefetch_count=3, concurrency=2) as subscription:
        assert subscription.consumer_tag == "tag"
        assert connection.channel.await_count == 2
        assert connection.channel.await_args_list[0].kwargs == {"publisher_confirms": False}
        assert connection.channel.await_args_list[1].kwargs == {"publisher_confirms": True, "on_return_raises": True}
        channel.get_exchange.assert_awaited_once_with("crawler.dlx", ensure=True)
        channel.set_qos.assert_awaited_once_with(prefetch_count=3)
        channel.get_queue.assert_awaited_once_with("page.fetched.content.queue", ensure=True)
        assert queue.consume.await_args.kwargs["no_ack"] is False
    connection.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_duplicate_event_id_is_rejected():
    item = event()
    body = item.model_dump_json().replace('{', '{"event_id":"' + str(item.event_id) + '",', 1).encode()
    processor = SimpleNamespace(process=AsyncMock())
    delivery = message(body)
    await consumer_callback(processor, concurrency=1, requeue_delay=0)(delivery)
    processor.process.assert_not_awaited()
    delivery.ack.assert_not_awaited()
    delivery.nack.assert_awaited_once_with(requeue=True)


@pytest.mark.asyncio
async def test_processing_is_bounded_and_cancellation_is_not_acknowledged():
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = 0
    async def process(item):
        nonlocal calls
        calls += 1
        entered.set()
        await release.wait()
        return ProcessingResult.COMPLETED
    processor = SimpleNamespace(process=process)
    callback = consumer_callback(processor, concurrency=1)
    first, second = message(event().model_dump_json().encode()), message(event().model_dump_json().encode())
    task1 = asyncio.create_task(callback(first))
    await asyncio.wait_for(entered.wait(), 2)
    task2 = asyncio.create_task(callback(second))
    await asyncio.sleep(0.05)
    assert calls == 1
    task1.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task1
    first.ack.assert_not_awaited()
    first.nack.assert_not_awaited()
    release.set()
    await asyncio.wait_for(task2, 2)
    assert calls == 2
    second.ack.assert_awaited_once()


@pytest.mark.asyncio
async def test_processor_exception_is_requeued_without_ack():
    processor = SimpleNamespace(process=AsyncMock(side_effect=TimeoutError("secret")))
    delivery = message(event().model_dump_json().encode())
    await consumer_callback(processor, concurrency=1, requeue_delay=0)(delivery)
    delivery.ack.assert_not_awaited()
    delivery.nack.assert_awaited_once_with(requeue=True)


@pytest.mark.asyncio
async def test_setup_failure_closes_robust_connection(monkeypatch):
    channel = SimpleNamespace(set_qos=AsyncMock(), get_exchange=AsyncMock(), get_queue=AsyncMock(side_effect=RuntimeError("missing queue")))
    connection = SimpleNamespace(channel=AsyncMock(return_value=channel), close=AsyncMock())
    monkeypatch.setattr("crawler_content.messaging.subscriptions.connect_robust", AsyncMock(return_value=connection))
    with pytest.raises(RuntimeError, match="missing queue"):
        async with open_subscription("amqp://test", SimpleNamespace(), prefetch_count=1, concurrency=1):
            pytest.fail("should not open")
    connection.close.assert_awaited_once()

@pytest.mark.asyncio
async def test_invalid_message_is_acked_only_after_confirmed_persistent_dlq_publish():
    from aio_pika import DeliveryMode
    from pamqp.commands import Basic

    processor = SimpleNamespace(process=AsyncMock())
    delivery = message(b"invalid")
    delivery.message_id = "original"
    sent = asyncio.Event()
    release = asyncio.Event()
    async def publish(outgoing, **kwargs):
        assert outgoing.body == delivery.body
        assert outgoing.delivery_mode == DeliveryMode.PERSISTENT
        assert outgoing.headers["original_message_id"] == "original"
        assert kwargs == {"routing_key": "page.fetched.content", "mandatory": True, "timeout": 5.0}
        sent.set()
        await release.wait()
        return Basic.Ack(delivery_tag=1)
    exchange = SimpleNamespace(publish=AsyncMock(side_effect=publish))
    task = asyncio.create_task(consumer_callback(processor, exchange, concurrency=1, requeue_delay=0)(delivery))
    await asyncio.wait_for(sent.wait(), 2)
    delivery.ack.assert_not_awaited()
    release.set()
    await task
    delivery.ack.assert_awaited_once()
    delivery.nack.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmation", [None, "nack", "error", "timeout"])
async def test_unsuccessful_dlq_handoff_requeues_without_ack(confirmation):
    from pamqp.commands import Basic

    if confirmation == "error":
        exchange = SimpleNamespace(publish=AsyncMock(side_effect=ConnectionError("secret")))
    elif confirmation == "timeout":
        exchange = SimpleNamespace(publish=AsyncMock(side_effect=TimeoutError("secret")))
    else:
        result = Basic.Nack(delivery_tag=1) if confirmation == "nack" else None
        exchange = SimpleNamespace(publish=AsyncMock(return_value=result))
    delivery = message(b"invalid")
    delivery.message_id = "original"
    await consumer_callback(SimpleNamespace(process=AsyncMock()), exchange, concurrency=1, requeue_delay=0)(delivery)
    delivery.ack.assert_not_awaited()
    delivery.nack.assert_awaited_once_with(requeue=True)


@pytest.mark.asyncio
async def test_transient_processing_retries_three_times_then_confirms_dlq(monkeypatch):
    from pamqp.commands import Basic

    delays = []
    async def sleep(delay):
        delays.append(delay)
    monkeypatch.setattr("crawler_content.messaging.consumer.asyncio.sleep", sleep)
    processor = SimpleNamespace(process=AsyncMock(side_effect=TimeoutError("secret")))
    exchange = SimpleNamespace(publish=AsyncMock(return_value=Basic.Ack(delivery_tag=1)))
    delivery = message(event().model_dump_json().encode())
    delivery.message_id = None
    await consumer_callback(processor, exchange, concurrency=1, requeue_delay=0)(delivery)
    assert processor.process.await_count == 3
    assert delays == [0.1, 0.2]
    exchange.publish.assert_awaited_once()
    delivery.ack.assert_awaited_once()


@pytest.mark.asyncio
async def test_final_failed_page_replays_dlq_handoff_without_ack_on_first_failure():
    from pamqp.commands import Basic

    processor = SimpleNamespace(process=AsyncMock(return_value=ProcessingResult.FINAL_FAILED))
    exchange = SimpleNamespace(publish=AsyncMock(side_effect=[ConnectionError(), Basic.Ack(delivery_tag=1)]))
    item = event()
    first, second = message(item.model_dump_json().encode()), message(item.model_dump_json().encode())
    first.message_id = second.message_id = str(item.event_id)
    callback = consumer_callback(processor, exchange, concurrency=1, requeue_delay=0)
    await callback(first)
    await callback(second)
    first.ack.assert_not_awaited()
    first.nack.assert_awaited_once_with(requeue=True)
    second.ack.assert_awaited_once()
    assert processor.process.await_count == 2


@pytest.mark.asyncio
async def test_dlq_replay_preserves_original_message_id():
    from pamqp.commands import Basic

    delivery = message(b"invalid")
    delivery.message_id = "stable-original-id"
    exchange = SimpleNamespace(publish=AsyncMock(return_value=Basic.Ack(delivery_tag=1)))
    await consumer_callback(SimpleNamespace(process=AsyncMock()), exchange, concurrency=1, requeue_delay=0)(delivery)
    assert exchange.publish.await_args.args[0].message_id == "stable-original-id"


@pytest.mark.asyncio
async def test_dlq_generates_message_id_only_when_original_missing():
    from pamqp.commands import Basic

    delivery = message(b"invalid")
    delivery.message_id = None
    exchange = SimpleNamespace(publish=AsyncMock(return_value=Basic.Ack(delivery_tag=1)))
    await consumer_callback(SimpleNamespace(process=AsyncMock()), exchange, concurrency=1, requeue_delay=0)(delivery)
    assert exchange.publish.await_args.args[0].message_id

@pytest.mark.asyncio
@pytest.mark.parametrize("interval", [0, -1, float("nan"), float("inf")])
async def test_monitor_rejects_invalid_poll_interval(interval):
    from crawler_content.messaging.subscriptions import ConsumerSubscriptions

    monitor = ConsumerSubscriptions(SimpleNamespace(), "tag")
    stop = asyncio.Event()
    stop.set()
    with pytest.raises(ValueError, match="Poll interval"):
        await monitor.run(stop, interval)


@pytest.mark.asyncio
async def test_subscription_isolates_consumer_from_dlq_publisher(monkeypatch):
    queue = SimpleNamespace(consume=AsyncMock(return_value="tag"))
    consumer_channel = SimpleNamespace(set_qos=AsyncMock(), get_queue=AsyncMock(return_value=queue))
    publisher_channel = SimpleNamespace(get_exchange=AsyncMock())
    connection = SimpleNamespace(channel=AsyncMock(side_effect=[consumer_channel, publisher_channel]), close=AsyncMock())
    monkeypatch.setattr("crawler_content.messaging.subscriptions.connect_robust", AsyncMock(return_value=connection))
    async with open_subscription("amqp://test", SimpleNamespace(), prefetch_count=3, concurrency=2) as subscription:
        assert subscription.channel is consumer_channel
        assert subscription.publisher_channel is publisher_channel
        consumer_channel.get_queue.assert_awaited_once_with("page.fetched.content.queue", ensure=True)
        publisher_channel.get_exchange.assert_awaited_once_with("crawler.dlx", ensure=True)
        assert connection.channel.await_args_list[1].kwargs == {"publisher_confirms": True, "on_return_raises": True}


@pytest.mark.asyncio
async def test_close_failure_does_not_mask_setup_failure(monkeypatch):
    channel = SimpleNamespace(set_qos=AsyncMock(side_effect=ValueError("setup failed")))
    connection = SimpleNamespace(channel=AsyncMock(return_value=channel),
                                 close=AsyncMock(side_effect=RuntimeError("close failed")))
    monkeypatch.setattr("crawler_content.messaging.subscriptions.connect_robust", AsyncMock(return_value=connection))
    with pytest.raises(ValueError, match="setup failed"):
        async with open_subscription("amqp://test", SimpleNamespace(), prefetch_count=1, concurrency=1):
            pytest.fail("should not open")
    connection.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_dlq_failure_attempts_nack_even_when_processed_flag_is_set():
    delivery = message(b"invalid")
    delivery.processed = True
    exchange = SimpleNamespace(publish=AsyncMock(side_effect=ConnectionError()))
    await consumer_callback(SimpleNamespace(process=AsyncMock()), exchange, concurrency=1, requeue_delay=0)(delivery)
    delivery.ack.assert_not_awaited()
    delivery.nack.assert_awaited_once_with(requeue=True)


@pytest.mark.asyncio
async def test_cancellation_during_dlq_publish_leaves_original_unsettled():
    started = asyncio.Event()
    async def publish(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()
    delivery = message(b"invalid")
    delivery.message_id = "stable"
    callback = consumer_callback(SimpleNamespace(process=AsyncMock()), SimpleNamespace(publish=publish), concurrency=1)
    task = asyncio.create_task(callback(delivery))
    await asyncio.wait_for(started.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    delivery.ack.assert_not_awaited()
    delivery.nack.assert_not_awaited()

@pytest.mark.asyncio
async def test_monitor_waits_for_automatic_recovery_without_reconnect():
    from crawler_content.messaging.subscriptions import ConsumerSubscriptions

    tag = "tag"
    underlay = SimpleNamespace(is_closed=False, consumers={})
    channel = SimpleNamespace(ready=AsyncMock(), get_underlay_channel=AsyncMock(return_value=underlay))
    monitor = ConsumerSubscriptions(channel, tag)
    stop = asyncio.Event()
    async def recover():
        await asyncio.sleep(0.05)
        underlay.consumers[tag] = object()
        await asyncio.sleep(0.05)
        stop.set()
    task = asyncio.create_task(recover())
    try:
        await asyncio.wait_for(monitor.run(stop, 0.01), 2)
    finally:
        await task
    assert monitor.health.healthy

@pytest.mark.asyncio
async def test_missing_subscription_stays_unhealthy_without_forced_reconnect(monkeypatch):
    from crawler_content.messaging import subscriptions

    monkeypatch.setattr(subscriptions, "_RECOVERY_GRACE_SECONDS", 0.05)
    underlay = SimpleNamespace(is_closed=False, consumers={})
    channel = SimpleNamespace(ready=AsyncMock(), get_underlay_channel=AsyncMock(return_value=underlay))
    monitor = subscriptions.ConsumerSubscriptions(channel, "tag")
    stop = asyncio.Event()
    task = asyncio.create_task(monitor.run(stop, 0.01))
    try:
        async with asyncio.timeout(1):
            while monitor.health.consecutive_failures == 0:
                await asyncio.sleep(0.01)
        assert not monitor.health.healthy
        underlay.consumers["tag"] = object()
        async with asyncio.timeout(1):
            while not monitor.health.healthy:
                await asyncio.sleep(0.01)
        assert monitor.health.consecutive_failures == 0
    finally:
        stop.set()
        await asyncio.wait_for(task, 1)


@pytest.mark.asyncio
async def test_recovery_grace_limits_a_stalled_channel_check(monkeypatch):
    from crawler_content.messaging import subscriptions

    monkeypatch.setattr(subscriptions, "_RECOVERY_GRACE_SECONDS", 0.1)
    calls = 0
    underlay = SimpleNamespace(is_closed=False, consumers={})
    async def ready():
        nonlocal calls
        calls += 1
        if calls > 1:
            await asyncio.Event().wait()
    channel = SimpleNamespace(ready=ready, get_underlay_channel=AsyncMock(return_value=underlay))
    monitor = subscriptions.ConsumerSubscriptions(channel, "tag")
    stop = asyncio.Event()
    task = asyncio.create_task(monitor.run(stop, 0.01))
    try:
        async with asyncio.timeout(0.5):
            while monitor.health.consecutive_failures == 0:
                await asyncio.sleep(0.01)
        assert not monitor.health.healthy
    finally:
        stop.set()
        await asyncio.wait_for(task, 1)


