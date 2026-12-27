"""Rehearse 0002 rollback using historical S7 components on the disposable stack."""

import asyncio
import json
import os
from pathlib import Path
from uuid import UUID, uuid4

import aio_pika
import asyncpg
import httpx
import pytest
from elasticsearch import AsyncElasticsearch
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_content.search.client import SearchClient
from crawler_content.search.rebuild import rebuild, validate_rebuild

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


async def frontier_test_auth(request):
    expected = httpx.URL(os.environ["CONTENT_E2E_FRONTIER_URL"])
    if (request.url.scheme, request.url.host, request.url.port) == (expected.scheme, expected.host, expected.port) and request.url.path.startswith("/internal/crawls"):
        request.headers["X-Internal-Secret"] = "content-e2e-api-internal-only"

LEGACY_IMAGE = "content-pv5-legacy-s7:334719c"


async def docker(*args):
    process = await asyncio.create_subprocess_exec(
        "docker", *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(45):
            stdout, stderr = await process.communicate()
        assert process.returncode == 0, stderr.decode(errors="replace")
        return stdout.decode(errors="replace").strip()
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def compose(*args):
    return await docker("compose", "--project-name", "content-audit-e2e", "--env-file",
                        "../../.env.example", "-f", "tests/e2e/compose.yml", *args)


async def input_queue():
    rows = json.loads(await compose("exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues",
                                    "--formatter=json", "name", "messages_ready", "messages_unacknowledged", "consumers"))
    return next(row for row in rows if row["name"] == "page.fetched.content.queue")


async def test_ac5_restore_historical_components_and_0002_schema():
    if os.environ.get("CONTENT_E2E") != "1" or os.environ.get("CONTENT_E2E_LEGACY_IMAGE") != LEGACY_IMAGE:
        pytest.skip("Requires isolated stack and image built from Git revision 334719c")
    case = uuid4().hex
    case_url = f"{os.environ['CONTENT_E2E_ORIGIN_URL']}/control/cases/{case}"
    frontier_url = os.environ["CONTENT_E2E_FRONTIER_URL"]
    origin = f"http://93.184.217.3:8080/pages/{case}/page.html"
    old_index = "content-pv5-old-" + uuid4().hex
    new_index = "content-pv5-new-" + uuid4().hex
    container = "content-pv5-legacy-" + uuid4().hex
    content = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                    password="content-e2e-admin-only", database="content_db")
    frontier = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                     password="content-e2e-admin-only", database="frontier_db")
    engine = create_async_engine("postgresql+asyncpg://content_e2e_admin:content-e2e-admin-only@127.0.0.1:25439/content_db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    es = AsyncElasticsearch(os.environ["CONTENT_TEST_ELASTICSEARCH_URL"], max_retries=0)
    stopped = False
    legacy_started = False

    async def checkpoint(crawl_id):
        return {
            "schema": await content.fetchval("SELECT version_num FROM alembic_version"),
            "pages": await content.fetch("SELECT to_jsonb(t) FROM pages t WHERE crawl_id=$1 ORDER BY id", crawl_id),
            "ledger": await content.fetch("SELECT event_id, received_event FROM processed_events WHERE received_event->>'crawl_id'=$1 ORDER BY event_id", str(crawl_id)),
            "outbox": await content.fetch("SELECT event_id, routing_key, payload, published_at FROM outbox_events WHERE payload->>'crawl_id'=$1 ORDER BY event_id", str(crawl_id)),
        }

    try:
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            assert (await client.post(case_url, json={
                "content_type": "text/html",
                "body": '<html><title>Legacy checkpoint</title><body>legacyword checkpoint '
                        '<a href="page.html">self</a></body></html>',
            })).status_code == 201
            created = await client.post(f"{frontier_url}/internal/crawls", json={"seed_urls": [origin]})
            assert created.status_code == 201
            crawl_id = UUID(created.json()["crawl_id"])
            assert (await client.post(f"{case_url}/bind", json={"crawl_id": str(crawl_id)})).status_code == 204
            for name in ("origin", "submit", "response"):
                assert (await client.post(f"{case_url}/release/{name}")).status_code == 204
            async with asyncio.timeout(60):
                while True:
                    page = await content.fetchrow("SELECT id, source_event_id, fetch_attempt, processing_state FROM pages WHERE crawl_id=$1", crawl_id)
                    state = await checkpoint(crawl_id)
                    ids = [row["event_id"] for row in state["outbox"]]
                    consumed = await frontier.fetchval("SELECT count(*) FROM processed_events WHERE event_id=ANY($1::uuid[])", ids)
                    if page and page["processing_state"] == "indexed" and len(ids) == 2 and all(row["published_at"] for row in state["outbox"]) and consumed == 2:
                        break
                    await asyncio.sleep(0.1)
            assert len(state["ledger"]) == 1
            event_body = state["ledger"][0]["received_event"].encode()
            source = (await es.get(index="content-e2e-pages", id=str(page["id"])))["_source"]
            await SearchClient(es, old_index).ensure_index()
            await es.index(index=old_index, id=str(page["id"]), document=source,
                           version=page["fetch_attempt"], version_type="external", refresh=True)
            old_uuid = (await es.indices.get_settings(index=old_index, flat_settings=True))[old_index]["settings"]["index.uuid"]
            await SearchClient(es, old_index).validate_deployment_index(old_uuid)
            assert (await es.get(index=old_index, id=str(page["id"])))["_source"] == source
            assert (await es.search(index=old_index, query={"match": {"text": "legacyword"}}))["hits"]["total"]["value"] == 1

            stopped = True
            await compose("stop", "content", "fetcher", "frontier")
            queues = await input_queue()
            assert queues["consumers"] == queues["messages_ready"] == queues["messages_unacknowledged"] == 0
            await compose("run", "--rm", "--no-deps", "content-migrate", "alembic", "downgrade", "0002_outbox_retry_schedule")
            saved = await checkpoint(crawl_id)
            assert saved["schema"] == "0002_outbox_retry_schedule"
            await compose("run", "--rm", "--no-deps", "content-bootstrap")
            await compose("run", "--rm", "--no-deps", "content-migrate", "alembic", "upgrade", "head")
            count = await content.fetchval("SELECT count(*) FROM pages WHERE processing_state='indexed'")
            assert await rebuild(sessions, es, new_index, old_index, create_only=True) == count
            assert await validate_rebuild(sessions, es, new_index, page["id"], "legacyword", "legacyword checkpoint") == count
            await compose("run", "--rm", "--no-deps", "content-migrate", "alembic", "downgrade", "0002_outbox_retry_schedule")
            assert await checkpoint(crawl_id) == saved
            assert await input_queue() == queues
            await SearchClient(es, old_index).validate_deployment_index(old_uuid)
            assert (await es.get(index=old_index, id=str(page["id"])))["_source"] == source

            fixture_dir = str(Path(__file__).resolve().parent)
            env = {
                "DATABASE_URL": "postgresql+asyncpg://content_e2e_admin:content-e2e-admin-only@postgres:5432/content_db",
                "RABBITMQ_URL": "amqp://content_e2e_broker:content-e2e-broker-only@rabbitmq:5672/",
                "ELASTICSEARCH_URL": "http://elasticsearch:9200", "ELASTICSEARCH_INDEX": old_index,
                "OBJECT_STORAGE_ENDPOINT": "http://minio:9000", "OBJECT_STORAGE_ACCESS_KEY": "content-e2e-minio",
                "OBJECT_STORAGE_SECRET_KEY": "content-e2e-minio-only", "OBJECT_STORAGE_BUCKET": "content-e2e-raw",
            }
            env_args = [arg for key, value in env.items() for arg in ("-e", f"{key}={value}")]
            await docker("run", "-d", "--name", container, "--network", "content-audit-e2e_control",
                         "-v", f"{fixture_dir}:/test:ro", *env_args, LEGACY_IMAGE, "python", "/test/pv5_legacy_runner.py")
            legacy_started = True
            async with asyncio.timeout(40):
                while "PV5_LEGACY_READY" not in await docker("logs", container):
                    await asyncio.sleep(0.2)
            result = await docker("exec", container, "python", "-c",
                                  "import json,urllib.request; print(json.load(urllib.request.urlopen('http://127.0.0.1:8000/internal/search?q=legacyword'))['total'])")
            assert result == "1"
            broker = await aio_pika.connect_robust(os.environ["CONTENT_TEST_RABBITMQ_URL"])
            try:
                channel = await broker.channel(publisher_confirms=True, on_return_raises=True)
                exchange = await channel.get_exchange("crawler.topic", ensure=True)
                await exchange.publish(aio_pika.Message(event_body, message_id=str(page["source_event_id"]),
                                                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
                                       "page.fetched", mandatory=True, timeout=5)
                async with asyncio.timeout(30):
                    while f"PV5_LEGACY_PROCESSED {page['source_event_id']} completed" not in await docker("logs", container):
                        await asyncio.sleep(0.2)
                async with asyncio.timeout(15):
                    while True:
                        current = await input_queue()
                        if current["messages_ready"] == current["messages_unacknowledged"] == 0:
                            break
                        await asyncio.sleep(0.1)
            finally:
                await broker.close()
            assert await checkpoint(crawl_id) == saved
            assert (await es.get(index=old_index, id=str(page["id"])))["_source"] == source
    finally:
        if legacy_started:
            await docker("rm", "-f", container)
        if stopped:
            if await content.fetchval("SELECT version_num FROM alembic_version") == "0002_outbox_retry_schedule":
                await compose("run", "--rm", "--no-deps", "content-bootstrap")
            await compose("run", "--rm", "--no-deps", "content-migrate", "alembic", "upgrade", "head")
        for index in (old_index, new_index):
            await es.options(ignore_status=404).indices.delete(index=index)
        await es.close()
        await engine.dispose()
        await frontier.close()
        await content.close()
        if stopped:
            await docker("start", "content-audit-e2e-frontier-1", "content-audit-e2e-fetcher-1", "content-audit-e2e-content-1")
            async with asyncio.timeout(60):
                for service in ("frontier", "fetcher", "content"):
                    while await docker("inspect", f"content-audit-e2e-{service}-1", "--format", "{{.State.Health.Status}}") != "healthy":
                        await asyncio.sleep(0.2)
