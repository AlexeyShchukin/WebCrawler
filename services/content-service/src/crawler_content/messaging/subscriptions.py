"""Register the existing Content queue on a robust connection."""
import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from aio_pika import connect_robust
from aio_pika.abc import (
    AbstractExchange,
    AbstractRobustChannel,
    AbstractRobustConnection,
)
from aiormq.abc import AbstractChannel

from crawler_content.application.processing import ContentProcessor
from crawler_content.messaging.consumer import consumer_callback
from crawler_content.workers.runner import WorkerHealth, run_worker

INPUT_QUEUE = "page.fetched.content.queue"
_CHANNEL_READY_TIMEOUT_SECONDS = 1.0
_RECOVERY_GRACE_SECONDS = 0.5
_RECOVERY_POLL_SECONDS = 0.05
logger = logging.getLogger(__name__)


class ConsumerSubscriptions:
    """Monitor the live Content consumer while aio-pika handles recovery."""

    def __init__(self, channel: AbstractRobustChannel, consumer_tag: str) -> None:
        if not isinstance(consumer_tag, str) or not consumer_tag:
            raise ValueError("A nonempty consumer tag is required")
        self._channel, self._tag = channel, consumer_tag
        self.health = WorkerHealth()

    async def get_ready_channel(self) -> AbstractChannel:
        await self._channel.ready()
        return await self._channel.get_underlay_channel()

    def is_registered(self, channel: AbstractChannel) -> bool:
        return not channel.is_closed and self._tag in channel.consumers

    async def run(self, stop: asyncio.Event, poll_interval_seconds: float = 1.0) -> None:
        async def iteration() -> bool:
            channel = await asyncio.wait_for(
                self.get_ready_channel(),
                timeout=_CHANNEL_READY_TIMEOUT_SECONDS
            )
            if not self.is_registered(channel) and not stop.is_set():
                self.health.healthy = False
                deadline = asyncio.get_running_loop().time() + _RECOVERY_GRACE_SECONDS
                while not stop.is_set():
                    remaining = deadline - asyncio.get_running_loop().time()
                    if remaining <= 0:
                        break
                    await asyncio.sleep(min(_RECOVERY_POLL_SECONDS, remaining))
                    remaining = deadline - asyncio.get_running_loop().time()
                    if remaining <= 0:
                        break
                    channel = await asyncio.wait_for(
                        self.get_ready_channel(),
                        timeout=remaining
                    )
                    if self.is_registered(channel):
                        return False
                if stop.is_set():
                    return False
                logger.warning("Content consumer was not restored")
                raise ConnectionError("Content subscription was not restored")
            return False

        await run_worker(iteration, stop, poll_interval_seconds, self.health)


@dataclass(frozen=True, slots=True)
class ConsumerSubscription:
    connection: AbstractRobustConnection
    channel: AbstractRobustChannel
    consumer_tag: str
    publisher_channel: AbstractRobustChannel
    topic: AbstractExchange | None = None


@asynccontextmanager
async def open_subscription(
        rabbitmq_url: str,
        processor: ContentProcessor,
        *,
        prefetch_count: int,
        concurrency: int,
        inflight: set[asyncio.Task] | None = None,
        require_topic: bool = False,
) -> AsyncIterator[ConsumerSubscription]:
    """Use broker-managed topology and close the connection on exit or setup failure."""
    if prefetch_count <= 0 or concurrency <= 0:
        raise ValueError("Prefetch and concurrency must be positive")
    connection = await connect_robust(rabbitmq_url)
    try:
        channel = await connection.channel(publisher_confirms=False)
        await channel.set_qos(prefetch_count=prefetch_count)
        publisher_channel = await connection.channel(
            publisher_confirms=True,
            on_return_raises=True
        )
        exchange = await publisher_channel.get_exchange("crawler.dlx", ensure=True)
        topic = await publisher_channel.get_exchange("crawler.topic", ensure=True) if require_topic else None
        queue = await channel.get_queue(INPUT_QUEUE, ensure=True)
        callback = consumer_callback(processor, exchange, concurrency=concurrency)

        async def tracked(message):
            task = asyncio.current_task()
            if inflight is not None and task is not None:
                inflight.add(task)
            try:
                await callback(message)
            finally:
                if inflight is not None and task is not None:
                    inflight.discard(task)

        tag = await queue.consume(tracked if inflight is not None else callback, no_ack=False)
        if not tag:
            raise RuntimeError("RabbitMQ did not provide a consumer tag")
        yield ConsumerSubscription(connection, channel, tag, publisher_channel, topic)
    except BaseException:
        try:
            await connection.close()
        except Exception as error:  # noqa: BLE001 - preserve the original setup or body exception.
            logger.warning("RabbitMQ cleanup failed (%s)", type(error).__name__)
        raise
    else:
        await connection.close()
