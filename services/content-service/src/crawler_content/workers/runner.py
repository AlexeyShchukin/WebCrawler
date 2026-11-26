"""Observable background worker with bounded infrastructure retry delays."""
import asyncio
import logging
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from aio_pika.exceptions import AMQPError, ChannelInvalidStateError

from crawler_content.failures import FailureDisposition, classify_failure

logger = logging.getLogger(__name__)


@dataclass
class WorkerHealth:
    healthy: bool = False
    consecutive_failures: int = 0


async def run_worker(
        operation: Callable[[],
        Awaitable[bool]],
        stop: asyncio.Event,
        poll_interval: float,
        health: WorkerHealth
) -> None:
    if not math.isfinite(poll_interval) or poll_interval <= 0:
        raise ValueError("Poll interval must be finite and positive")
    while not stop.is_set():
        try:
            work_done = await operation()
        except Exception as error:
            health.healthy = False
            if not isinstance(error, (AMQPError, ChannelInvalidStateError)) and (
                    classify_failure(error).disposition is not FailureDisposition.RETRYABLE
            ):
                logger.error("Background worker terminated (%s)", type(error).__name__)
                raise
            health.consecutive_failures += 1
            logger.warning("Worker iteration failed (%s)", type(error).__name__)
            delay = min(30.0, poll_interval * 2 ** min(health.consecutive_failures, 10))
        else:
            health.healthy = True
            health.consecutive_failures = 0
            if work_done:
                continue
            delay = poll_interval
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
        except TimeoutError:
            pass
