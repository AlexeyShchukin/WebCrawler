"""Test-only boundary hooks, mounted solely into the disposable Content process."""

import json
import os

import aiohttp
from aio_pika.exchange import Exchange

from crawler_content.application.persistence import ContentPersistence
from crawler_content.search.client import SearchClient


async def _gate(stage, identity):
    async with (aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=None)) as session,
                session.post(f"{os.environ['CONTENT_E2E_GATES_URL']}/gates/{stage}/{identity}/hit") as response):
        response.raise_for_status()


_prepare = ContentPersistence.prepare


async def _prepare_with_gate(self, event, *args, **kwargs):
    result = await _prepare(self, event, *args, **kwargs)
    await _gate("after_a", event.event_id)
    return result


_index = SearchClient.index_document


async def _index_with_gate(self, page_id, *args, **kwargs):
    await _gate("before_es", page_id)
    result = await _index(self, page_id, *args, **kwargs)
    await _gate("after_es", page_id)
    return result


_complete = ContentPersistence.complete


async def _complete_with_gate(self, page_id, *args, **kwargs):
    result = await _complete(self, page_id, *args, **kwargs)
    await _gate("after_b", page_id)
    return result


_publish = Exchange.publish


async def _publish_with_gate(self, message, *args, **kwargs):
    if self.name == "crawler.topic" and message.message_id:
        await _gate("outbox_before_publish", message.message_id)
        routing_key = kwargs.get("routing_key")
        payload = json.loads(message.body) if getattr(message, "body", None) and routing_key else {}
        crawl_gate = f"{payload['crawl_id']}-{routing_key}" if payload.get("crawl_id") else None
        if crawl_gate:
            await _gate("outbox_before_crawl", crawl_gate)
        result = await _publish(self, message, *args, **kwargs)
        if crawl_gate:
            await _gate("outbox_after_crawl", crawl_gate)
        await _gate("outbox_after_confirm", message.message_id)
        return result
    return await _publish(self, message, *args, **kwargs)


if os.environ.get("CONTENT_E2E_GATES_URL"):
    ContentPersistence.prepare = _prepare_with_gate
    SearchClient.index_document = _index_with_gate
    ContentPersistence.complete = _complete_with_gate
    Exchange.publish = _publish_with_gate
