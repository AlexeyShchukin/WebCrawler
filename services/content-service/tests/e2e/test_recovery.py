"""Recovery checks against the disposable full-service Compose project."""

import asyncio
import json
import os
from uuid import UUID, uuid4

import aioboto3
import asyncpg
import httpx
import pytest
from aio_pika import DeliveryMode, Message, connect_robust
from botocore.config import Config
from crawler_contracts import PageFetchedEvent
from elasticsearch import AsyncElasticsearch
from pamqp.commands import Basic
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_content.application.persistence import ContentPersistence
from crawler_content.messaging.replay import replay_one
from crawler_content.search.client import SearchClient
from crawler_content.search.rebuild import rebuild, validate_rebuild

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


async def frontier_test_auth(request):
    expected = httpx.URL(os.environ["CONTENT_E2E_FRONTIER_URL"])
    if (request.url.scheme, request.url.host, request.url.port) == (expected.scheme, expected.host, expected.port) and request.url.path.startswith("/internal/crawls"):
        request.headers["X-Internal-Secret"] = "content-e2e-api-internal-only"



async def compose(*args):
    process = await asyncio.create_subprocess_exec(
        "docker", "compose", "--project-name", "content-audit-e2e",
        "--env-file", "../../.env.example", "-f", "tests/e2e/compose.yml", *args,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(30):
            stdout, stderr = await process.communicate()
        assert process.returncode == 0, stderr.decode(errors="replace")
        return stdout
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def queue_state(name="page.fetched.content.queue"):
    output = await compose(
        "exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues", "--formatter=json",
        "name", "messages_ready", "messages_unacknowledged", "consumers",
    )
    return next(row for row in json.loads(output) if row["name"] == name)


async def start_content():
    process = await asyncio.create_subprocess_exec(
        "docker", "start", "content-audit-e2e-content-1",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    async with asyncio.timeout(30):
        _, stderr = await process.communicate()
    assert process.returncode == 0, stderr.decode(errors="replace")


@pytest.mark.parametrize("boundary", ["after_a", "after_es", "after_b", "duplicate", "es_outage"])
async def test_restart_at_durable_boundary_redelivers_original_event(boundary):
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    fixture = os.environ["CONTENT_E2E_ORIGIN_URL"]
    frontier = os.environ["CONTENT_E2E_FRONTIER_URL"]
    gates = os.environ["CONTENT_E2E_GATES_URL"]
    case_url = f"{fixture}/control/cases/{case}"
    origin = f"http://93.184.217.3:8080/pages/{case}/page.html"
    db = await asyncpg.connect(
        host="127.0.0.1", port=25439, user="content_e2e_admin",
        password="content-e2e-admin-only", database="content_db",
    )
    killed = False
    replica = False
    es_paused = False
    gate = None
    try:
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            if boundary == "es_outage":
                assert (await queue_state("page.fetched.content.dlq"))["messages_ready"] == 0
            response = await client.post(case_url, json={
                "content_type": "text/html",
                "body": '<html><title>Recovery specimen</title><body>recoveryword '
                        '<a href="page.html">self</a></body></html>',
            })
            assert response.status_code == 201
            created = await client.post(f"{frontier}/internal/crawls", json={"seed_urls": [origin]})
            assert created.status_code == 201, created.text
            crawl_id = UUID(created.json()["crawl_id"])
            assert (await client.post(f"{case_url}/bind", json={"crawl_id": str(crawl_id)})).status_code == 204
            assert (await client.post(f"{case_url}/release/origin")).status_code == 204
            async with asyncio.timeout(30):
                while True:
                    state = (await client.get(case_url)).json()
                    if state["submissions"]:
                        break
                    await asyncio.sleep(0.1)
            event = state["submissions"][0]["payload"]["event"]
            event_id = UUID(event["event_id"])
            gate = f"{gates}/gates/after_a/{event_id}"
            assert (await client.post(f"{gate}/arm")).status_code == 201
            for name in ("submit", "response"):
                assert (await client.post(f"{case_url}/release/{name}")).status_code == 204
            assert (await client.get(f"{gate}/reached", timeout=30)).status_code == 204
            page = await db.fetchrow("SELECT id, fetch_attempt, projection_version, processing_state FROM pages WHERE source_event_id=$1", event_id)
            assert page is not None and page["fetch_attempt"] == 1 and page["processing_state"] == "indexing_pending"
            assert await db.fetchval("SELECT count(*) FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id)) == 0
            prior_ids = None
            if boundary not in {"after_a", "duplicate"}:
                gate_boundary = "before_es" if boundary == "es_outage" else boundary
                next_gate = f"{gates}/gates/{gate_boundary}/{page['id']}"
                assert (await client.post(f"{next_gate}/arm")).status_code == 201
                assert (await client.post(f"{gate}/release")).status_code == 204
                gate = next_gate
                assert (await client.get(f"{gate}/reached", timeout=30)).status_code == 204
                current = await db.fetchrow("SELECT fetch_attempt, processing_state FROM pages WHERE id=$1", page["id"])
                assert current["fetch_attempt"] == 1
                assert current["processing_state"] == ("indexed" if boundary == "after_b" else "indexing_pending")
                expected = 2 if boundary == "after_b" else 0
                assert await db.fetchval("SELECT count(*) FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id)) == expected
                if boundary != "es_outage":
                    document = await client.get(f"{os.environ['CONTENT_TEST_ELASTICSEARCH_URL']}/content-e2e-pages/_doc/{page['id']}")
                    assert document.status_code == 200
                    assert document.json()["_version"] == page["projection_version"]
                if boundary == "after_b":
                    prior_ids = {row["event_id"] for row in await db.fetch("SELECT event_id FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id))}
            state = await queue_state()
            assert state["messages_unacknowledged"] == 1 and state["messages_ready"] == 0
            if boundary == "es_outage":
                await compose("pause", "elasticsearch")
                es_paused = True
                assert (await client.post(f"{gate}/release")).status_code == 204
                async with asyncio.timeout(90):
                    while (await queue_state("page.fetched.content.dlq"))["messages_ready"] != 1:
                        await asyncio.sleep(0.1)
                pending = await db.fetchrow("SELECT fetch_attempt, processing_state FROM pages WHERE id=$1", page["id"])
                assert pending["fetch_attempt"] == 1 and pending["processing_state"] == "indexing_pending"
                assert await db.fetchval("SELECT count(*) FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id)) == 0
                await compose("unpause", "elasticsearch")
                es_paused = False
                assert await replay_one(os.environ["CONTENT_TEST_RABBITMQ_URL"])
            elif boundary == "duplicate":
                await compose("run", "--detach", "--no-deps", "--name", "content-audit-e2e-replica", "content")
                replica = True
                async with asyncio.timeout(40):
                    while (await queue_state())["consumers"] != 2:
                        await asyncio.sleep(0.1)
                connection = await connect_robust(os.environ["CONTENT_TEST_RABBITMQ_URL"])
                try:
                    channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
                    exchange = await channel.get_exchange("crawler.topic", ensure=True)
                    confirmation = await exchange.publish(
                        Message(json.dumps(event).encode(), message_id=str(event_id),
                                content_type="application/json", delivery_mode=DeliveryMode.PERSISTENT),
                        routing_key="page.fetched", mandatory=True, timeout=5,
                    )
                    assert isinstance(confirmation, Basic.Ack)
                finally:
                    await connection.close()
                async with asyncio.timeout(30):
                    while True:
                        duplicate_state = await db.fetchval("SELECT processing_state FROM pages WHERE id=$1", page["id"])
                        counts = await queue_state()
                        if duplicate_state == "indexed" and counts["messages_unacknowledged"] == 1:
                            break
                        await asyncio.sleep(0.1)
            else:
                await compose("kill", "-s", "SIGKILL", "content")
                killed = True
                async with asyncio.timeout(20):
                    while True:
                        state = await queue_state()
                        if state["messages_ready"] == 1 and state["messages_unacknowledged"] == 0:
                            break
                        await asyncio.sleep(0.1)
            assert (await client.post(f"{gate}/release")).status_code == 204
            if killed:
                await start_content()
                killed = False
            async with asyncio.timeout(60):
                while True:
                    current = await db.fetchrow("SELECT id, fetch_attempt, processing_state FROM pages WHERE source_event_id=$1", event_id)
                    output = await db.fetch("SELECT routing_key, published_at FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id))
                    status = (await client.get(f"{frontier}/internal/crawls/{crawl_id}")).json()
                    if current["processing_state"] == "indexed" and len(output) == 2 and all(r["published_at"] for r in output) and status["url_counts"].get("fetched") == 1:
                        break
                    await asyncio.sleep(0.1)
            assert current["id"] == page["id"] and current["fetch_attempt"] == 1
            assert sorted(row["routing_key"] for row in output) == ["links.extracted", "page.processed"]
            if prior_ids is not None:
                assert {row["event_id"] for row in await db.fetch("SELECT event_id FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id))} == prior_ids
            assert await db.fetchval("SELECT count(*) FROM processed_events WHERE event_id=$1", event_id) == 1
            async with asyncio.timeout(20):
                while True:
                    state = await queue_state()
                    if state["messages_unacknowledged"] == state["messages_ready"] == 0:
                        break
                    await asyncio.sleep(0.1)
    finally:
        if gate:
            async with httpx.AsyncClient(timeout=5) as client:
                await client.post(f"{gate}/release")
        if killed:
            await start_content()
        if es_paused:
            await compose("unpause", "elasticsearch")
        if replica:
            process = await asyncio.create_subprocess_exec("docker", "rm", "-f", "content-audit-e2e-replica")
            assert await process.wait() == 0
        await db.close()


@pytest.mark.parametrize("mode", ["s3_outage", "missing"])
async def test_snapshot_failure_and_recovery(mode):
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    case_url = f"{os.environ['CONTENT_E2E_ORIGIN_URL']}/control/cases/{case}"
    frontier = os.environ["CONTENT_E2E_FRONTIER_URL"]
    origin = f"http://93.184.217.3:8080/pages/{case}/page.html"
    db = await asyncpg.connect(
        host="127.0.0.1", port=25439, user="content_e2e_admin",
        password="content-e2e-admin-only", database="content_db",
    )
    minio_paused = False
    try:
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            assert (await client.post(case_url, json={
                "content_type": "text/html", "body": "<html><body>missing snapshot</body></html>",
            })).status_code == 201
            created = await client.post(f"{frontier}/internal/crawls", json={"seed_urls": [origin]})
            assert created.status_code == 201
            crawl_id = UUID(created.json()["crawl_id"])
            assert (await client.post(f"{case_url}/bind", json={"crawl_id": str(crawl_id)})).status_code == 204
            assert (await client.post(f"{case_url}/release/origin")).status_code == 204
            async with asyncio.timeout(30):
                while True:
                    state = (await client.get(case_url)).json()
                    if state["submissions"]:
                        break
                    await asyncio.sleep(0.1)
            event = state["submissions"][0]["payload"]["event"]
            if mode == "missing":
                async with aioboto3.Session().client(
                    "s3", endpoint_url=os.environ["CONTENT_TEST_S3_ENDPOINT"],
                    aws_access_key_id=os.environ["CONTENT_TEST_S3_ACCESS_KEY"],
                    aws_secret_access_key=os.environ["CONTENT_TEST_S3_SECRET_KEY"],
                    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
                ) as storage:
                    await storage.delete_object(Bucket="content-e2e-raw", Key=event["content_ref"])
            else:
                assert (await queue_state("page.fetched.content.dlq"))["messages_ready"] == 0
                await compose("pause", "minio")
                minio_paused = True
            for name in ("submit", "response"):
                assert (await client.post(f"{case_url}/release/{name}")).status_code == 204
            if mode == "s3_outage":
                async with asyncio.timeout(120):
                    while (await queue_state("page.fetched.content.dlq"))["messages_ready"] != 1:
                        await asyncio.sleep(0.1)
                assert await db.fetchval("SELECT count(*) FROM pages WHERE source_event_id=$1", UUID(event["event_id"])) == 0
                await compose("unpause", "minio")
                minio_paused = False
                assert await replay_one(os.environ["CONTENT_TEST_RABBITMQ_URL"])
            async with asyncio.timeout(40):
                while True:
                    page = await db.fetchrow("SELECT processing_state, fetch_attempt FROM pages WHERE source_event_id=$1", UUID(event["event_id"]))
                    output = await db.fetch("SELECT routing_key, published_at FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id))
                    status = (await client.get(f"{frontier}/internal/crawls/{crawl_id}")).json()
                    expected_state = "failed" if mode == "missing" else "indexed"
                    expected_count = 1 if mode == "missing" else 2
                    frontier_state = "failed" if mode == "missing" else "fetched"
                    if page and page["processing_state"] == expected_state and len(output) == expected_count and all(row["published_at"] for row in output) and status["url_counts"].get(frontier_state) == 1:
                        break
                    await asyncio.sleep(0.1)
            assert page["fetch_attempt"] == 1
            assert sorted(row["routing_key"] for row in output) == (
                ["page.failed"] if mode == "missing" else ["links.extracted", "page.processed"]
            )
            assert await db.fetchval("SELECT count(*) FROM processed_events WHERE event_id=$1", UUID(event["event_id"])) == 1
            if mode == "missing":
                async with asyncio.timeout(30):
                    while (await queue_state("page.fetched.content.dlq"))["messages_ready"] != 1:
                        await asyncio.sleep(0.1)
                connection = await connect_robust(os.environ["CONTENT_TEST_RABBITMQ_URL"])
                try:
                    channel = await connection.channel()
                    queue = await channel.get_queue("page.fetched.content.dlq", ensure=True)
                    message = await queue.get(timeout=5)
                    assert message.message_id == event["event_id"]
                    assert json.loads(message.body)["event_id"] == event["event_id"]
                    await message.ack()
                finally:
                    await connection.close()
    finally:
        if minio_paused:
            await compose("unpause", "minio")
        await db.close()


@pytest.mark.parametrize("boundary", ["outbox_before_crawl", "outbox_after_crawl", "reordered"])
async def test_outbox_recovers_after_publisher_interruption(boundary):
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    case_url = f"{os.environ['CONTENT_E2E_ORIGIN_URL']}/control/cases/{case}"
    frontier = os.environ["CONTENT_E2E_FRONTIER_URL"]
    origin = f"http://93.184.217.3:8080/pages/{case}/page.html"
    db = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                               password="content-e2e-admin-only", database="content_db")
    frontier_db = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                        password="content-e2e-admin-only", database="frontier_db")
    broker = await connect_robust(os.environ["CONTENT_TEST_RABBITMQ_URL"])
    killed = False
    replica = False
    gate = None
    try:
        channel = await broker.channel()
        exchange = await channel.get_exchange("crawler.topic", ensure=True)
        observer = await channel.declare_queue(exclusive=True, auto_delete=True)
        await observer.bind(exchange, routing_key="links.extracted")
        deliveries = []

        async def capture(message):
            deliveries.append((message.message_id, json.loads(message.body)))

        await observer.consume(capture, no_ack=True)
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            assert (await client.post(case_url, json={
                "content_type": "text/html",
                "body": '<html><body>publisher recovery <a href="page.html">self</a></body></html>',
            })).status_code == 201
            created = await client.post(f"{frontier}/internal/crawls", json={"seed_urls": [origin]})
            assert created.status_code == 201
            crawl_id = UUID(created.json()["crawl_id"])
            assert (await client.post(f"{case_url}/bind", json={"crawl_id": str(crawl_id)})).status_code == 204
            gate_boundary = "outbox_before_crawl" if boundary == "reordered" else boundary
            gate = f"{os.environ['CONTENT_E2E_GATES_URL']}/gates/{gate_boundary}/{crawl_id}-links.extracted"
            assert (await client.post(f"{gate}/arm")).status_code == 201
            for name in ("origin", "submit", "response"):
                assert (await client.post(f"{case_url}/release/{name}")).status_code == 204
            assert (await client.get(f"{gate}/reached", timeout=60)).status_code == 204
            rows = await db.fetch("SELECT event_id, routing_key, published_at FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id))
            assert len(rows) == 2
            link_event = next(row for row in rows if row["routing_key"] == "links.extracted")
            assert link_event["published_at"] is None
            ids = {row["event_id"] for row in rows}
            if boundary == "outbox_after_crawl":
                async with asyncio.timeout(30):
                    while not any(item[0] == str(link_event["event_id"]) for item in deliveries):
                        await asyncio.sleep(0.1)
            else:
                assert not any(item[0] == str(link_event["event_id"]) for item in deliveries)
            if boundary == "reordered":
                await compose("run", "--detach", "--no-deps", "--name", "content-audit-e2e-replica", "content")
                replica = True
                async with asyncio.timeout(45):
                    while True:
                        status = (await client.get(f"{frontier}/internal/crawls/{crawl_id}")).json()
                        if status["url_counts"].get("fetched") == 1:
                            break
                        await asyncio.sleep(0.1)
                assert await frontier_db.fetchval("SELECT count(*) FROM links WHERE crawl_id=$1", crawl_id) == 0
            else:
                await compose("kill", "-s", "SIGKILL", "content")
                killed = True
                assert await db.fetchval("SELECT published_at FROM outbox_events WHERE event_id=$1", link_event["event_id"]) is None
            assert (await client.post(f"{gate}/release")).status_code == 204
            if killed:
                await start_content()
                killed = False
            async with asyncio.timeout(60):
                while True:
                    rows = await db.fetch("SELECT event_id, routing_key, published_at FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id))
                    edges = await frontier_db.fetchval("SELECT count(*) FROM links WHERE crawl_id=$1", crawl_id)
                    status = (await client.get(f"{frontier}/internal/crawls/{crawl_id}")).json()
                    observed = [item for item in deliveries if item[0] == str(link_event["event_id"])]
                    required = 2 if boundary == "outbox_after_crawl" else 1
                    if len(rows) == 2 and all(row["published_at"] for row in rows) and edges == 1 and status["url_counts"].get("fetched") == 1 and len(observed) >= required:
                        break
                    await asyncio.sleep(0.1)
            assert {row["event_id"] for row in rows} == ids
            assert await frontier_db.fetchval("SELECT count(*) FROM processed_events WHERE event_id=$1", link_event["event_id"]) == 1
    finally:
        if gate:
            async with httpx.AsyncClient(timeout=5) as client:
                await client.post(f"{gate}/release")
        if killed:
            await start_content()
        if replica:
            process = await asyncio.create_subprocess_exec("docker", "rm", "-f", "content-audit-e2e-replica")
            assert await process.wait() == 0
        await broker.close()
        await frontier_db.close()
        await db.close()


async def test_unroutable_dlq_requeues_and_replay_preserves_identity():
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    case_url = f"{os.environ['CONTENT_E2E_ORIGIN_URL']}/control/cases/{case}"
    frontier = os.environ["CONTENT_E2E_FRONTIER_URL"]
    origin = f"http://93.184.217.3:8080/pages/{case}/page.html"
    db = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                               password="content-e2e-admin-only", database="content_db")
    broker = await connect_robust(os.environ["CONTENT_TEST_RABBITMQ_URL"])
    channel = await broker.channel(publisher_confirms=True, on_return_raises=True)
    dlx = await channel.get_exchange("crawler.dlx", ensure=True)
    queue = await channel.get_queue("page.fetched.content.dlq", ensure=True)
    unbound = False
    try:
        assert (await queue_state("page.fetched.content.dlq"))["messages_ready"] == 0
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            assert (await client.post(case_url, json={"content_type": "text/html", "body": "<html>deleted</html>"})).status_code == 201
            created = await client.post(f"{frontier}/internal/crawls", json={"seed_urls": [origin]})
            assert created.status_code == 201
            crawl_id = UUID(created.json()["crawl_id"])
            assert (await client.post(f"{case_url}/bind", json={"crawl_id": str(crawl_id)})).status_code == 204
            assert (await client.post(f"{case_url}/release/origin")).status_code == 204
            async with asyncio.timeout(30):
                while True:
                    state = (await client.get(case_url)).json()
                    if state["submissions"]:
                        break
                    await asyncio.sleep(0.1)
            event = state["submissions"][0]["payload"]["event"]
            async with aioboto3.Session().client(
                "s3", endpoint_url=os.environ["CONTENT_TEST_S3_ENDPOINT"],
                aws_access_key_id=os.environ["CONTENT_TEST_S3_ACCESS_KEY"],
                aws_secret_access_key=os.environ["CONTENT_TEST_S3_SECRET_KEY"],
                config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
            ) as storage:
                await storage.delete_object(Bucket="content-e2e-raw", Key=event["content_ref"])
            await queue.unbind(dlx, routing_key="page.fetched.content")
            unbound = True
            for name in ("submit", "response"):
                assert (await client.post(f"{case_url}/release/{name}")).status_code == 204
            async with asyncio.timeout(40):
                while True:
                    page = await db.fetchrow("SELECT processing_state, fetch_attempt FROM pages WHERE source_event_id=$1", UUID(event["event_id"]))
                    state = await queue_state()
                    if page and page["processing_state"] == "failed" and state["messages_unacknowledged"] == 1:
                        break
                    await asyncio.sleep(0.1)
            assert page["fetch_attempt"] == 1
            assert (await queue_state("page.fetched.content.dlq"))["messages_ready"] == 0
            await queue.bind(dlx, routing_key="page.fetched.content")
            unbound = False
            async with asyncio.timeout(40):
                while (await queue_state("page.fetched.content.dlq"))["messages_ready"] != 1:
                    await asyncio.sleep(0.1)
            assert await replay_one(os.environ["CONTENT_TEST_RABBITMQ_URL"])
            async with asyncio.timeout(40):
                while (await queue_state("page.fetched.content.dlq"))["messages_ready"] != 1:
                    await asyncio.sleep(0.1)
            message = await queue.get(timeout=5)
            assert message.message_id == event["event_id"]
            assert json.loads(message.body) == event
            await message.ack()
            assert await db.fetchval("SELECT count(*) FROM processed_events WHERE event_id=$1", UUID(event["event_id"])) == 1
            assert await db.fetchval("SELECT count(*) FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id)) == 1
    finally:
        if unbound:
            await queue.bind(dlx, routing_key="page.fetched.content")
        await broker.close()
        await db.close()


async def test_rebuild_from_postgres_after_all_raw_snapshots_are_removed():
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    case_url = f"{os.environ['CONTENT_E2E_ORIGIN_URL']}/control/cases/{case}"
    frontier = os.environ["CONTENT_E2E_FRONTIER_URL"]
    origin = f"http://93.184.217.3:8080/pages/{case}/page.html"
    db = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                               password="content-e2e-admin-only", database="content_db")
    engine = create_async_engine(
        "postgresql+asyncpg://content_e2e_admin:content-e2e-admin-only@127.0.0.1:25439/content_db"
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    search = AsyncElasticsearch(os.environ["CONTENT_TEST_ELASTICSEARCH_URL"])
    stopped = False
    target = f"content-e2e-rebuild-{case}"
    try:
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            assert (await client.post(case_url, json={
                "content_type": "text/html",
                "body": "<html><title>Rebuild specimen</title><body>rebuild unique snapshotless</body></html>",
            })).status_code == 201
            created = await client.post(f"{frontier}/internal/crawls", json={"seed_urls": [origin]})
            assert created.status_code == 201
            crawl_id = UUID(created.json()["crawl_id"])
            assert (await client.post(f"{case_url}/bind", json={"crawl_id": str(crawl_id)})).status_code == 204
            for name in ("origin", "submit", "response"):
                assert (await client.post(f"{case_url}/release/{name}")).status_code == 204
            async with asyncio.timeout(60):
                while True:
                    page = await db.fetchrow("SELECT id, content_ref, projection_version FROM pages WHERE crawl_id=$1 AND processing_state='indexed'", crawl_id)
                    status = (await client.get(f"{frontier}/internal/crawls/{crawl_id}")).json()
                    if page and status["url_counts"].get("fetched") == 1:
                        break
                    await asyncio.sleep(0.1)
            await compose("stop", "content", "fetcher")
            stopped = True
            before_pages = await db.fetch("SELECT id, projection_version, processing_state FROM pages ORDER BY id")
            before_outbox = await db.fetch("SELECT event_id, published_at FROM outbox_events ORDER BY event_id")
            before_ledger = await db.fetch("SELECT event_id FROM processed_events ORDER BY event_id")
            async with aioboto3.Session().client(
                "s3", endpoint_url=os.environ["CONTENT_TEST_S3_ENDPOINT"],
                aws_access_key_id=os.environ["CONTENT_TEST_S3_ACCESS_KEY"],
                aws_secret_access_key=os.environ["CONTENT_TEST_S3_SECRET_KEY"],
                config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
            ) as storage:
                result = await storage.list_objects_v2(Bucket="content-e2e-raw")
                assert not result.get("IsTruncated")
                objects = result.get("Contents", [])
                assert any(item["Key"] == page["content_ref"] for item in objects)
                for item in objects:
                    await storage.delete_object(Bucket="content-e2e-raw", Key=item["Key"])
                assert not (await storage.list_objects_v2(Bucket="content-e2e-raw")).get("Contents")
            expected = await db.fetchval("SELECT count(*) FROM pages WHERE processing_state='indexed'")
            assert await rebuild(sessions, search, target, "content-e2e-pages", create_only=True) == expected
            assert await validate_rebuild(sessions, search, target, page["id"], "snapshotless", "rebuild unique") == expected
            document = await search.get(index=target, id=str(page["id"]))
            assert document["_version"] == page["projection_version"]
            assert document["_source"]["title"] == "Rebuild specimen"
            assert await db.fetch("SELECT id, projection_version, processing_state FROM pages ORDER BY id") == before_pages
            assert await db.fetch("SELECT event_id, published_at FROM outbox_events ORDER BY event_id") == before_outbox
            assert await db.fetch("SELECT event_id FROM processed_events ORDER BY event_id") == before_ledger
    finally:
        if stopped:
            for container in ("content-audit-e2e-content-1", "content-audit-e2e-fetcher-1"):
                process = await asyncio.create_subprocess_exec("docker", "start", container)
                assert await process.wait() == 0
        await search.close()
        await engine.dispose()
        await db.close()


async def test_ac5_pre_b_restore_detects_frontier_event_id_divergence():
    """Replay in a disposable checkpoint copy can allocate IDs already consumed by Frontier."""
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    clone_name = "content_test_pv5_" + uuid4().hex
    assert len(clone_name) == len("content_test_pv5_") + 32 and clone_name.isidentifier()
    case_url = f"{os.environ['CONTENT_E2E_ORIGIN_URL']}/control/cases/{case}"
    gates = os.environ["CONTENT_E2E_GATES_URL"]
    frontier_url = os.environ["CONTENT_E2E_FRONTIER_URL"]
    origin = f"http://93.184.217.3:8080/pages/{case}/page.html"
    admin = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                  password="content-e2e-admin-only", database="postgres")
    content = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                    password="content-e2e-admin-only", database="content_db")
    frontier = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                     password="content-e2e-admin-only", database="frontier_db")
    clone = None
    clone_engine = None
    cloned = False
    stopped = False
    armed = []
    try:
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            assert (await client.post(case_url, json={
                "content_type": "text/html",
                "body": '<html><title>Rollback specimen</title><body>checkpoint '
                        '<a href="page.html">self</a></body></html>',
            })).status_code == 201
            created = await client.post(f"{frontier_url}/internal/crawls", json={"seed_urls": [origin]})
            assert created.status_code == 201
            crawl_id = UUID(created.json()["crawl_id"])
            assert (await client.post(f"{case_url}/bind", json={"crawl_id": str(crawl_id)})).status_code == 204
            assert (await client.post(f"{case_url}/release/origin")).status_code == 204
            async with asyncio.timeout(30):
                while True:
                    state = (await client.get(case_url)).json()
                    if state["submissions"]:
                        break
                    await asyncio.sleep(0.1)
            raw_event = state["submissions"][0]["payload"]["event"]
            event = PageFetchedEvent.model_validate(raw_event)
            after_a = f"{gates}/gates/after_a/{event.event_id}"
            assert (await client.post(f"{after_a}/arm")).status_code == 201
            armed.append(after_a)
            for name in ("submit", "response"):
                assert (await client.post(f"{case_url}/release/{name}")).status_code == 204
            assert (await client.get(f"{after_a}/reached", timeout=30)).status_code == 204
            page = await content.fetchrow("SELECT id, fetch_attempt, projection_version, processing_state FROM pages WHERE source_event_id=$1", event.event_id)
            assert page and page["fetch_attempt"] == 1 and page["processing_state"] == "indexing_pending"
            after_es = f"{gates}/gates/after_es/{page['id']}"
            assert (await client.post(f"{after_es}/arm")).status_code == 201
            armed.append(after_es)
            assert (await client.post(f"{after_a}/release")).status_code == 204
            assert (await client.get(f"{after_es}/reached", timeout=30)).status_code == 204
            assert (await queue_state())["messages_unacknowledged"] == 1
            assert await content.fetchval("SELECT count(*) FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id)) == 0
            await content.close()
            content = None
            await compose("stop", "content")
            stopped = True
            assert (await client.post(f"{after_es}/release")).status_code == 204
            state = await queue_state()
            assert state["consumers"] == 0 and state["messages_ready"] == 1 and state["messages_unacknowledged"] == 0
            assert await admin.fetchval("SELECT count(*) FROM pg_stat_activity WHERE datname='content_db'") == 0
            await admin.execute(f'CREATE DATABASE "{clone_name}" WITH TEMPLATE content_db')
            cloned = True
            clone = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                          password="content-e2e-admin-only", database=clone_name)
            snapshot = await clone.fetchrow("SELECT id, fetch_attempt, projection_version, processing_state FROM pages WHERE source_event_id=$1", event.event_id)
            assert dict(snapshot) == dict(page)
            assert await clone.fetchval("SELECT count(*) FROM processed_events WHERE event_id=$1", event.event_id) == 1
            assert await clone.fetchval("SELECT count(*) FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id)) == 0

            await start_content()
            stopped = False
            content = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                            password="content-e2e-admin-only", database="content_db")
            async with asyncio.timeout(60):
                while True:
                    rows = await content.fetch("SELECT event_id, routing_key, payload FROM outbox_events WHERE payload->>'crawl_id'=$1 AND published_at IS NOT NULL", str(crawl_id))
                    ids = [row["event_id"] for row in rows]
                    consumed = await frontier.fetchval("SELECT count(*) FROM processed_events WHERE event_id=ANY($1::uuid[])", ids)
                    if len(rows) == 2 and consumed == 2:
                        break
                    await asyncio.sleep(0.1)
            assert {row["routing_key"] for row in rows} == {"links.extracted", "page.processed"}
            assert await frontier.fetchval("SELECT count(*) FROM links WHERE crawl_id=$1", crawl_id) == 1
            original_ids = set(ids)
            restored_ids = {row["event_id"] for row in await clone.fetch("SELECT event_id FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id))}
            # Operator reconciliation detects external IDs absent from the checkpoint copy.
            assert original_ids - restored_ids == original_ids

            clone_engine = create_async_engine(
                f"postgresql+asyncpg://content_e2e_admin:content-e2e-admin-only@127.0.0.1:25439/{clone_name}"
            )
            persistence = ContentPersistence(async_sessionmaker(clone_engine, expire_on_commit=False))
            restored = await persistence.load(event)
            assert restored and restored.state == "indexing_pending"
            assert await persistence.complete(restored.page_id, restored.fetch_attempt,
                                              projection_version=restored.projection_version) == "indexed"
            regenerated = await clone.fetch("SELECT event_id, routing_key, payload FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id))
            assert len(regenerated) == 2
            assert {row["routing_key"] for row in regenerated} == {row["routing_key"] for row in rows}
            assert {row["event_id"] for row in regenerated}.isdisjoint(original_ids)
            assert all(json.loads(row["payload"])["fetch_attempt"] == event.fetch_attempt for row in regenerated)
            def business_payload(row):
                return {key: value for key, value in json.loads(row["payload"]).items()
                        if key not in {"event_id", "created_at"}}
            assert {row["routing_key"]: business_payload(row) for row in regenerated} == {
                row["routing_key"]: business_payload(row) for row in rows
            }
            # No publisher or broker replay uses the incompatible copy.
            assert await frontier.fetchval("SELECT count(*) FROM processed_events WHERE event_id=ANY($1::uuid[])",
                                           [row["event_id"] for row in regenerated]) == 0
    finally:
        for gate in armed:
            async with httpx.AsyncClient(timeout=5) as cleanup_client:
                await cleanup_client.post(f"{gate}/release")
        if stopped:
            await start_content()
        if clone_engine is not None:
            await clone_engine.dispose()
        if clone is not None:
            await clone.close()
        if content is not None:
            await content.close()
        await frontier.close()
        if cloned:
            await admin.execute(f'DROP DATABASE "{clone_name}" WITH (FORCE)')
        await admin.close()


async def test_ac5_drained_checkpoint_and_previous_index_configuration():
    """Freeze real workers, rebuild separately, and restart against the recorded index."""
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    case_url = f"{os.environ['CONTENT_E2E_ORIGIN_URL']}/control/cases/{case}"
    frontier_url = os.environ["CONTENT_E2E_FRONTIER_URL"]
    origin = f"http://93.184.217.3:8080/pages/{case}/page.html"
    target = "content-pv5-checkpoint-" + uuid4().hex
    replica = "content-pv5-restore-" + uuid4().hex
    content = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                    password="content-e2e-admin-only", database="content_db")
    frontier = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                     password="content-e2e-admin-only", database="frontier_db")
    engine = create_async_engine(
        "postgresql+asyncpg://content_e2e_admin:content-e2e-admin-only@127.0.0.1:25439/content_db"
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    es = AsyncElasticsearch(os.environ["CONTENT_TEST_ELASTICSEARCH_URL"], max_retries=0)
    stopped = False
    replica_created = False

    async def content_checkpoint(crawl_id):
        return {
            "schema": await content.fetchval("SELECT version_num FROM alembic_version"),
            "pages": await content.fetch("SELECT id, url_id, fetch_attempt, projection_version, processing_state FROM pages WHERE crawl_id=$1 ORDER BY id", crawl_id),
            "ledger": await content.fetch("SELECT event_id, received_event FROM processed_events WHERE received_event->>'crawl_id'=$1 ORDER BY event_id", str(crawl_id)),
            "outbox": await content.fetch("SELECT event_id, routing_key, payload, published_at FROM outbox_events WHERE payload->>'crawl_id'=$1 ORDER BY event_id", str(crawl_id)),
        }

    async def broker_checkpoint():
        records = json.loads(await compose("exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues",
                                           "--formatter=json", "name", "messages_ready", "messages_unacknowledged", "consumers"))
        required = {"page.fetched.content.queue", "page.fetched.content.dlq", "links.extracted.queue",
                    "page.processed.queue", "page.failed.queue"}
        result = {row["name"]: row for row in records if row["name"] in required}
        assert set(result) == required
        return result

    async def image_id(name):
        process = await asyncio.create_subprocess_exec("docker", "inspect", name, "--format", "{{.Image}}",
                                                       stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        output, error = await asyncio.wait_for(process.communicate(), 10)
        assert process.returncode == 0, error.decode(errors="replace")
        return output.decode().strip()

    try:
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            assert (await client.post(case_url, json={
                "content_type": "text/html",
                "body": '<html><title>Rollback checkpoint</title><body>restore checkpoint marker '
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
                    state = await content_checkpoint(crawl_id)
                    status = (await client.get(f"{frontier_url}/internal/crawls/{crawl_id}")).json()
                    sent_ids = [row["event_id"] for row in state["outbox"]]
                    consumed = await frontier.fetchval("SELECT count(*) FROM processed_events WHERE event_id=ANY($1::uuid[])", sent_ids)
                    if len(state["pages"]) == 1 and len(state["outbox"]) == 2 and all(row["published_at"] for row in state["outbox"]) and status["url_counts"].get("fetched") == 1 and consumed == 2:
                        break
                    await asyncio.sleep(0.1)
            page_id = state["pages"][0]["id"]
            assert state["pages"][0]["processing_state"] == "indexed"
            assert len(state["ledger"]) == 1
            async with asyncio.timeout(20):
                while True:
                    input_state = await queue_state()
                    if input_state["messages_ready"] == input_state["messages_unacknowledged"] == 0:
                        break
                    await asyncio.sleep(0.1)
            previous_index = "content-e2e-pages"
            previous_image = await image_id("content-audit-e2e-content-1")
            assert previous_image.startswith("sha256:")
            previous_uuid = (await es.indices.get_settings(index=previous_index, flat_settings=True))[previous_index]["settings"]["index.uuid"]
            configured_uuid = (await compose("exec", "-T", "content", "python", "-c",
                                             "from pathlib import Path; print(Path('/shared/index_uuid').read_text().strip())")).decode().strip()
            assert configured_uuid == previous_uuid
            await SearchClient(es, previous_index).validate_deployment_index(previous_uuid)
            old_count = await validate_rebuild(sessions, es, previous_index, page_id, "checkpoint", "rollback checkpoint")
            old_doc = await es.get(index=previous_index, id=str(page_id))

            stopped = True
            await compose("stop", "content", "fetcher", "frontier")
            for service in ("content", "fetcher", "frontier"):
                container = f"content-audit-e2e-{service}-1"
                process = await asyncio.create_subprocess_exec("docker", "inspect", container, "--format", "{{.State.Running}}",
                                                               stdout=asyncio.subprocess.PIPE)
                output, _ = await asyncio.wait_for(process.communicate(), 10)
                assert process.returncode == 0 and output.decode().strip() == "false"
            saved = await content_checkpoint(crawl_id)
            assert saved == state
            recovery_point = await content.fetchval("SELECT pg_current_wal_lsn()")
            assert recovery_point
            queues = await broker_checkpoint()
            assert all(row["consumers"] == row["messages_ready"] == row["messages_unacknowledged"] == 0
                       for row in queues.values())
            assert await rebuild(sessions, es, target, previous_index, create_only=True) == old_count
            assert await validate_rebuild(sessions, es, target, page_id, "checkpoint", "rollback checkpoint") == old_count
            assert await content_checkpoint(crawl_id) == saved
            assert await broker_checkpoint() == queues
            await SearchClient(es, previous_index).validate_deployment_index(previous_uuid)
            assert (await es.get(index=previous_index, id=str(page_id)))["_source"] == old_doc["_source"]

            await compose("run", "--detach", "--no-deps", "--name", replica,
                          "-e", f"ELASTICSEARCH_INDEX={previous_index}",
                          "-e", f"ELASTICSEARCH_INDEX_UUID={previous_uuid}",
                          "content", "uvicorn", "crawler_content.app:create_managed_app", "--factory",
                          "--host", "0.0.0.0", "--port", "8000")
            replica_created = True
            async with asyncio.timeout(45):
                while (await queue_state())["consumers"] != 1:
                    await asyncio.sleep(0.1)
            process = await asyncio.create_subprocess_exec(
                "docker", "exec", replica, "python", "-c",
                "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health',timeout=5); "
                "print(os.environ['POSTGRES_USER'],os.environ['ELASTICSEARCH_INDEX'],os.environ['ELASTICSEARCH_INDEX_UUID'])",
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            output, error = await asyncio.wait_for(process.communicate(), 10)
            assert process.returncode == 0, error.decode(errors="replace")
            assert output.decode().strip() == f"content_runtime {previous_index} {previous_uuid}"
            assert await image_id(replica) == previous_image
            assert await content_checkpoint(crawl_id) == saved
            assert (await es.get(index=previous_index, id=str(page_id)))["_source"] == old_doc["_source"]
    finally:
        if replica_created:
            process = await asyncio.create_subprocess_exec("docker", "rm", "-f", replica,
                                                           stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            await asyncio.wait_for(process.communicate(), 20)
            assert process.returncode == 0
        await es.options(ignore_status=404).indices.delete(index=target)
        await es.close()
        await engine.dispose()
        await frontier.close()
        await content.close()
        if stopped:
            process = await asyncio.create_subprocess_exec("docker", "start", "content-audit-e2e-frontier-1",
                                                           "content-audit-e2e-fetcher-1", "content-audit-e2e-content-1",
                                                           stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
            await asyncio.wait_for(process.communicate(), 20)
            assert process.returncode == 0
            async with asyncio.timeout(60):
                for service in ("frontier", "fetcher", "content"):
                    while True:
                        probe = await asyncio.create_subprocess_exec(
                            "docker", "inspect", f"content-audit-e2e-{service}-1", "--format", "{{.State.Health.Status}}",
                            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                        )
                        output, error = await probe.communicate()
                        assert probe.returncode == 0, error.decode(errors="replace")
                        if output.decode().strip() == "healthy":
                            break
                        await asyncio.sleep(0.2)
