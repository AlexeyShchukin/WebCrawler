"""Validate, process, and safely settle Content input deliveries."""
import asyncio
import logging
from collections.abc import Awaitable, Callable
from uuid import uuid4

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractExchange, AbstractIncomingMessage
from crawler_contracts import PageFetchedEvent
from pamqp.commands import Basic

from crawler_content.application.processing import ContentProcessor, ProcessingResult
from crawler_content.failures import FailureDisposition, classify_failure

logger = logging.getLogger(__name__)
CONSUMER_NAME = "page.fetched.content"
MAX_INPUT_BYTES = 65536
_MAX_ATTEMPTS = 3
_PUBLISH_TIMEOUT = 5.0


def consumer_callback(
        processor: ContentProcessor,
        dead_letter_exchange: AbstractExchange | None = None,
        *,
        concurrency: int,
        requeue_delay: float = 1.0,
) -> Callable[[AbstractIncomingMessage], Awaitable[None]]:
    """ACK completed work or a confirmed, routable durable DLQ handoff."""
    if concurrency <= 0 or requeue_delay < 0:
        raise ValueError("Consumer concurrency must be positive and delay nonnegative")
    semaphore = asyncio.Semaphore(concurrency)

    async def consume(message: AbstractIncomingMessage) -> None:
        async with (semaphore):
            for attempt in range(_MAX_ATTEMPTS):
                try:
                    if len(message.body) > MAX_INPUT_BYTES:
                        raise ValueError("Incoming event exceeds the size limit")
                    event = PageFetchedEvent.from_message_json(message.body)
                    outcome = await processor.process(event)
                except Exception as error:  # noqa: BLE001 - failed deliveries require safe settlement.
                    if (
                            classify_failure(error).disposition is FailureDisposition.RETRYABLE
                            and attempt < _MAX_ATTEMPTS - 1
                    ):
                        await asyncio.sleep(0.1 * 2 ** attempt)
                        continue
                    logger.warning(
                        "Consumer %s failed (%s)",
                        CONSUMER_NAME,
                        type(error).__name__
                    )
                    break
                if outcome in (ProcessingResult.COMPLETED, ProcessingResult.IGNORED):
                    await message.ack()
                    return
                break
            try:
                if dead_letter_exchange is None:
                    raise RuntimeError("DLQ exchange unavailable")
                original_message_id = message.message_id
                outbound = Message(
                    body=message.body,
                    delivery_mode=DeliveryMode.PERSISTENT,
                    content_type="application/json",
                    message_id=original_message_id or str(uuid4()),
                    headers={
                        "original_message_id": original_message_id or "",
                        "consumer": CONSUMER_NAME
                    },
                )
                confirmation = await dead_letter_exchange.publish(
                    outbound,
                    routing_key=CONSUMER_NAME,
                    mandatory=True,
                    timeout=_PUBLISH_TIMEOUT,
                )
                if not isinstance(confirmation, Basic.Ack):
                    raise ConnectionError("DLQ publication not confirmed")
            except Exception as error:  # noqa: BLE001 - any failed handoff must preserve the original.
                logger.warning(
                    "DLQ handoff failed for %s (%s)",
                    CONSUMER_NAME,
                    type(error).__name__
                )
                await asyncio.sleep(requeue_delay)
                try:
                    await message.nack(requeue=True)
                except Exception as nack_error:  # noqa: BLE001 - closed channel leaves delivery unsettled.
                    logger.warning(
                        "Cannot requeue %s (%s)",
                        CONSUMER_NAME,
                        type(nack_error).__name__
                    )
                return
            await message.ack()

    return consume
