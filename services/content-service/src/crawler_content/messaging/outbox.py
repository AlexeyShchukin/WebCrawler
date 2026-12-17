"""Publish committed outbox events with broker confirms."""
import asyncio
import json
from asyncio import CancelledError
from datetime import timedelta

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractExchange
from aio_pika.exceptions import PublishError
from pamqp.commands import Basic
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from crawler_content.models import OutboxEvent
from crawler_content.models.base import utc_now
from crawler_content.workers.runner import WorkerHealth, run_worker


class OutboxPublisher:
    """Publish one locked outbox row and persist its confirmation or failure."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession],
                 exchanges: dict[str, AbstractExchange]) -> None:
        self._session_factory = session_factory
        self._exchanges = exchanges
        self.health = WorkerHealth()

    async def publish_pending_once(self) -> bool:
        publication_error: Exception | None = None
        async with self._session_factory() as session, session.begin():
            event = await session.scalar(select(OutboxEvent).where(
                OutboxEvent.published_at.is_(None),
                OutboxEvent.failed_at.is_(None),
                or_(OutboxEvent.next_attempt_at.is_(None),
                    OutboxEvent.next_attempt_at <= func.clock_timestamp()))
                                         .order_by(OutboxEvent.created_at, OutboxEvent.event_id)
                                         .with_for_update(skip_locked=True).limit(1))
            if event is None:
                return False
            event.publish_attempts += 1
            try:
                exchange = self._exchanges[event.exchange_name]
                if getattr(exchange, "internal", False) is True:
                    raise ValueError("Cannot publish to an internal exchange")
                outbound = Message(
                    body=json.dumps(event.payload, separators=(",", ":")).encode(),
                    content_type="application/json",
                    message_id=str(event.event_id),
                    delivery_mode=DeliveryMode.PERSISTENT
                )
            except (KeyError, TypeError, ValueError) as error:
                event.failed_at = utc_now()
                event.next_attempt_at = None
                event.last_publish_error = type(error).__name__[:1024]
                return True
            diagnostic_error: Exception | None = None
            try:
                confirmation = await exchange.publish(
                    outbound,
                    routing_key=event.routing_key, mandatory=True, timeout=5.0,
                )
                if not isinstance(confirmation, Basic.Ack):
                    raise ConnectionError("RabbitMQ did not positively confirm publication")
            except CancelledError as error:
                task = asyncio.current_task()
                if task is None or task.cancelling():
                    raise
                publication_error = ConnectionError("RabbitMQ confirmation interrupted by transport recovery")
                publication_error.__cause__ = error
                diagnostic_error = publication_error
            except Exception as error:  # noqa: BLE001 - persist diagnostics before deciding whether to retry.
                publication_error = error
                diagnostic_error = error
            else:
                event.published_at = utc_now()
                event.next_attempt_at = None
                event.last_publish_error = None
                return True
            event.last_publish_error = type(diagnostic_error).__name__[:1024]
            delay = min(30, 2 ** min(event.publish_attempts - 1, 5))
            event.next_attempt_at = func.clock_timestamp() + timedelta(seconds=delay)
        if publication_error is not None:
            raise publication_error
        return False

    async def run(self, stop_event: asyncio.Event, poll_interval_seconds: float) -> None:
        async def publish_ready() -> bool:
            try:
                return await self.publish_pending_once()
            except PublishError as error:
                delivery = error.message.delivery
                if isinstance(delivery, Basic.Return) and delivery.reply_code == 312:
                    return True
                raise

        await run_worker(publish_ready, stop_event, poll_interval_seconds, self.health)
