"""Confirmed replay retains the source delivery until publish succeeds."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aio_pika import DeliveryMode
from pamqp.commands import Basic

from crawler_content.messaging.replay import replay_delivery, replay_one


@pytest.mark.asyncio
@pytest.mark.parametrize("message_id", ["stable-id", None])
async def test_replay_preserves_body_identity_and_acks_after_confirm(message_id):
    message = SimpleNamespace(body=b"original event", message_id=message_id, content_type="application/json", ack=AsyncMock())

    async def publish(outbound, **kwargs):
        message.ack.assert_not_awaited()
        assert outbound.body == message.body and outbound.message_id == message_id
        assert outbound.delivery_mode == DeliveryMode.PERSISTENT
        assert kwargs == {"routing_key": "page.fetched.content.queue", "mandatory": True, "timeout": 5.0}
        return Basic.Ack(delivery_tag=1)

    await replay_delivery(message, SimpleNamespace(publish=AsyncMock(side_effect=publish)))
    message.ack.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [TimeoutError(), ConnectionError(), None, Basic.Nack(delivery_tag=1)])
async def test_failed_or_unconfirmed_replay_leaves_source_unacked(failure):
    message = SimpleNamespace(body=b"original event", message_id="stable-id", content_type="application/json", ack=AsyncMock())
    publish = AsyncMock(side_effect=failure) if isinstance(failure, Exception) else AsyncMock(return_value=failure)
    with pytest.raises((ConnectionError, TimeoutError)):
        await replay_delivery(message, SimpleNamespace(publish=publish))
    message.ack.assert_not_awaited()


@pytest.mark.asyncio
async def test_replay_one_closes_unacked_delivery_after_lost_confirm(monkeypatch):
    message = SimpleNamespace(body=b"original event", message_id="original", content_type=None, ack=AsyncMock())
    queue = SimpleNamespace(get=AsyncMock(return_value=message))
    source = SimpleNamespace(get_queue=AsyncMock(return_value=queue))
    exchange = SimpleNamespace(publish=AsyncMock(side_effect=TimeoutError()))
    publisher = SimpleNamespace(default_exchange=exchange)
    connection = SimpleNamespace(channel=AsyncMock(side_effect=[source, publisher]), close=AsyncMock())
    monkeypatch.setattr("crawler_content.messaging.replay.connect_robust", AsyncMock(return_value=connection))
    with pytest.raises(TimeoutError):
        await replay_one("amqp://test")
    assert connection.channel.await_args_list[0].kwargs == {"publisher_confirms": False}
    assert connection.channel.await_args_list[1].kwargs == {"publisher_confirms": True, "on_return_raises": True}
    message.ack.assert_not_awaited()
    connection.close.assert_awaited_once()
