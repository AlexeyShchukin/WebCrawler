"""Replay one Content DLQ delivery after an operator resolves its cause."""

import asyncio
import os
import sys

from aio_pika import DeliveryMode, Message, connect_robust
from aio_pika.abc import AbstractExchange, AbstractIncomingMessage
from pamqp.commands import Basic

from crawler_content.messaging.subscriptions import INPUT_QUEUE

_DLQ = "page.fetched.content.dlq"
_PUBLISH_TIMEOUT = 5.0


async def replay_delivery(message: AbstractIncomingMessage, exchange: AbstractExchange) -> None:
    """Republish original bytes and acknowledge only after a routable confirm."""
    outbound = Message(
        body=message.body,
        message_id=message.message_id,
        content_type=message.content_type,
        delivery_mode=DeliveryMode.PERSISTENT,
    )
    confirmation = await exchange.publish(
        outbound,
        routing_key=INPUT_QUEUE,
        mandatory=True,
        timeout=_PUBLISH_TIMEOUT,
    )
    if not isinstance(confirmation, Basic.Ack):
        raise ConnectionError("Replay publication not confirmed")
    await message.ack()


async def replay_one(rabbitmq_url: str) -> bool:
    """Replay at most one delivery; closing the channel returns any unacked source."""
    connection = await connect_robust(rabbitmq_url)
    try:
        source = await connection.channel(publisher_confirms=False)
        publisher = await connection.channel(publisher_confirms=True, on_return_raises=True)
        queue = await source.get_queue(_DLQ, ensure=True)
        message = await queue.get(fail=False, timeout=_PUBLISH_TIMEOUT)
        if message is None:
            return False
        await replay_delivery(message, publisher.default_exchange)
        return True
    finally:
        await connection.close()


def main() -> None:
    try:
        replayed = asyncio.run(replay_one(os.environ["RABBITMQ_URL"]))
    except Exception as error:  # noqa: BLE001 - command output must not leak broker details.
        print(f"DLQ replay failed ({type(error).__name__})", file=sys.stderr)
        raise SystemExit(1) from None
    print("One delivery replayed" if replayed else "DLQ is empty")


if __name__ == "__main__":
    main()
