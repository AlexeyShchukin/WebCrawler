"""PV5 rollback rehearsals on disposable PostgreSQL and Elasticsearch."""

import asyncio
import json
from types import SimpleNamespace
from uuid import uuid4

import aio_pika
import conftest as root_conftest
import pytest
from alembic.config import Config
from sqlalchemy import select, text

from alembic import command
from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.types import KeywordScore
from crawler_content.messaging.outbox import OutboxPublisher
from crawler_content.models import OutboxEvent, Page, ProcessedEvent
from crawler_content.search.client import SearchClient
from crawler_content.search.document import build_search_document
from crawler_content.search.rebuild import rebuild, validate_rebuild

from . import test_broker_delivery, test_persistence, test_search_client

sessions = test_persistence.sessions
isolated_search_index = test_search_client.isolated_search_index
broker_channel = test_broker_delivery.broker_channel
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.fixture
def isolated_database():
    """Keep destructive migration rehearsals separate from the session test database."""
    yield from root_conftest.isolated_database.__wrapped__()


async def test_ac5_pre_restart_rollback_preserves_checkpoint_and_verified_index(
    isolated_database, sessions, isolated_search_index,
):
    """No worker or broker is started between checkpoint and schema rollback."""
    client, old_index = isolated_search_index
    target = "content-test-" + uuid4().hex
    persistence = ContentPersistence(sessions)
    event = test_persistence.page_event()
    page = await persistence.prepare(event, test_persistence.extracted(), (KeywordScore("alpha", 0.8),))
    await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
    old_search = SearchClient(client, old_index)
    await old_search.ensure_index()
    document = build_search_document(page.page_id, page.crawl_id, page.url, page.title, page.text, ["alpha"])
    await client.index(index=old_index, id=str(page.page_id), document=document,
                       version=event.fetch_attempt, version_type="external", refresh=True)
    old_uuid = (await client.indices.get_settings(index=old_index, flat_settings=True))[old_index]["settings"]["index.uuid"]
    await old_search.validate_deployment_index(old_uuid)
    old_document = await client.get(index=old_index, id=str(page.page_id))
    assert old_document["_source"] == document
    assert (await client.search(index=old_index, query={"match": {"text": "body"}}))["hits"]["total"]["value"] == 1

    async def checkpoint():
        async with sessions() as session:
            params = {"crawl_id": event.crawl_id, "crawl_text": str(event.crawl_id)}
            return {
                "pages": (await session.execute(text("SELECT to_jsonb(t) FROM pages t WHERE crawl_id=:crawl_id ORDER BY id"), params)).scalars().all(),
                "processed_events": (await session.execute(text("SELECT to_jsonb(t) FROM processed_events t WHERE received_event->>'crawl_id'=:crawl_text ORDER BY id"), params)).scalars().all(),
                "outbox_events": (await session.execute(text("SELECT to_jsonb(t) FROM outbox_events t WHERE payload->>'crawl_id'=:crawl_text ORDER BY event_id"), params)).scalars().all(),
            }

    try:
        await asyncio.to_thread(command.downgrade, Config("alembic.ini"), "0002_outbox_retry_schedule")
        saved = await checkpoint()
        assert len(saved["pages"]) == len(saved["processed_events"]) == 1
        assert len(saved["outbox_events"]) == 2
        assert all(row["published_at"] is None for row in saved["outbox_events"])

        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")
        async with sessions() as session:
            count = await session.scalar(text("SELECT count(*) FROM pages WHERE processing_state='indexed'"))
        assert await rebuild(sessions, client, target, old_index, create_only=True) == count
        assert await validate_rebuild(sessions, client, target, page.page_id, "text", "text body") == count
        await asyncio.to_thread(command.downgrade, Config("alembic.ini"), "0002_outbox_retry_schedule")

        assert await checkpoint() == saved
        async with sessions() as session:
            assert await session.scalar(text("SELECT version_num FROM alembic_version")) == "0002_outbox_retry_schedule"
        await old_search.validate_deployment_index(old_uuid)
        restored = await client.get(index=old_index, id=str(page.page_id))
        assert (restored["_source"], restored["_version"]) == (document, event.fetch_attempt)
        assert (await client.search(index=old_index, query={"match": {"text": "body"}}))["hits"]["total"]["value"] == 1
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")


async def test_ac5_known_non_sample_corruption_requires_fresh_rebuild(sessions, isolated_search_index):
    client, old_index = isolated_search_index
    target = "content-test-" + uuid4().hex
    persistence = ContentPersistence(sessions)
    pages = []
    for _ in range(2):
        event = test_persistence.page_event()
        page = await persistence.prepare(event, test_persistence.extracted(), (KeywordScore("alpha", 0.8),))
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        pages.append(page)
    sample, damaged = pages
    expected = build_search_document(damaged.page_id, damaged.crawl_id, damaged.url,
                                     damaged.title, damaged.text, ["alpha"])

    async def checkpoint():
        async with sessions() as session:
            return {
                table: (await session.execute(text(f"SELECT to_jsonb(t) FROM {table} AS t ORDER BY {key}"))).scalars().all()
                for table, key in (("pages", "id"), ("processed_events", "id"), ("outbox_events", "event_id"))
            }

    try:
        async with sessions() as session:
            count = await session.scalar(text("SELECT count(*) FROM pages WHERE processing_state='indexed'"))
        assert await rebuild(sessions, client, old_index, "inactive-index", create_only=True) == count
        assert await validate_rebuild(sessions, client, old_index, sample.page_id, "text", "text body") == count
        saved = await checkpoint()
        original_uuid = (await client.indices.get_settings(index=old_index, flat_settings=True))[old_index]["settings"]["index.uuid"]
        # Fault injection into the retained test index only: preserve ID and external version.
        corrupted = {**expected, "text": "known corrupted text"}
        await client.index(index=old_index, id=str(damaged.page_id), document=corrupted,
                           version=damaged.projection_version, version_type="external_gte", refresh=True)
        await SearchClient(client, old_index).validate_deployment_index(original_uuid)
        assert await validate_rebuild(sessions, client, old_index, sample.page_id, "text", "text body") == count
        old_document = await client.get(index=old_index, id=str(damaged.page_id))
        assert old_document["_version"] == damaged.projection_version
        assert old_document["_source"] == corrupted and old_document["_source"] != expected

        assert await rebuild(sessions, client, target, old_index, create_only=True) == count
        assert await validate_rebuild(sessions, client, target, sample.page_id, "text", "text body") == count
        repaired = await client.get(index=target, id=str(damaged.page_id))
        assert repaired["_source"] == expected and repaired["_version"] == damaged.projection_version
        assert (await client.get(index=old_index, id=str(damaged.page_id)))["_source"] == corrupted
        assert await checkpoint() == saved
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)


async def test_ac5_publisher_confirm_closes_simple_rollback_gate(sessions, broker_channel):
    """An accepted publication survives a DB rollback even when the page revision is unchanged."""
    event = test_persistence.page_event()
    persistence = ContentPersistence(sessions)
    page = await persistence.prepare(event, test_persistence.extracted(), (KeywordScore("alpha", 0.8),))
    await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
    exchange = await broker_channel.declare_exchange("content-test-" + uuid4().hex,
                                                     aio_pika.ExchangeType.TOPIC, auto_delete=True)
    queue = await broker_channel.declare_queue(exclusive=True, auto_delete=True)
    await queue.bind(exchange, routing_key="#")
    async with sessions() as session:
        version_before = (await session.get(Page, page.page_id)).projection_version
        ledger_before = list(await session.scalars(select(ProcessedEvent.event_id).where(
            ProcessedEvent.event_id == event.event_id)))
        rows = list(await session.scalars(select(OutboxEvent).where(
            OutboxEvent.payload["crawl_id"].astext == str(event.crawl_id))))
        checkpoint = {row.event_id: (row.routing_key, row.payload, row.published_at, row.publish_attempts)
                      for row in rows}
    assert len(ledger_before) == 1 and len(checkpoint) == 2
    assert all(value[2] is None for value in checkpoint.values())
    assert await queue.get(fail=False, timeout=1) is None

    confirmed = asyncio.Event()

    async def publish_then_hold(*args, **kwargs):
        confirmation = await exchange.publish(*args, **kwargs)
        confirmed.set()
        await asyncio.Event().wait()
        return confirmation

    task = asyncio.create_task(OutboxPublisher(sessions, {
        "crawler.topic": SimpleNamespace(publish=publish_then_hold),
    }).publish_pending_once())
    try:
        await asyncio.wait_for(confirmed.wait(), 10)
        first = await queue.get(timeout=5)
        sent_id = next(event_id for event_id in checkpoint if str(event_id) == first.message_id)
        assert json.loads(first.body) == checkpoint[sent_id][1]
        await first.ack()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async with sessions() as session:
        assert (await session.get(Page, page.page_id)).projection_version == version_before
        assert list(await session.scalars(select(ProcessedEvent.event_id).where(
            ProcessedEvent.event_id == event.event_id))) == ledger_before
        after = list(await session.scalars(select(OutboxEvent).where(
            OutboxEvent.payload["crawl_id"].astext == str(event.crawl_id))))
        assert {row.event_id: (row.routing_key, row.payload, row.published_at, row.publish_attempts)
                for row in after} == checkpoint
    assert await OutboxPublisher(sessions, {"crawler.topic": exchange}).publish_pending_once()
    duplicate = await queue.get(timeout=5)
    assert duplicate.message_id == str(sent_id) and json.loads(duplicate.body) == checkpoint[sent_id][1]
    await duplicate.ack()
    async with sessions() as session:
        assert (await session.get(OutboxEvent, sent_id)).published_at is not None
        assert (await session.get(Page, page.page_id)).projection_version == version_before
