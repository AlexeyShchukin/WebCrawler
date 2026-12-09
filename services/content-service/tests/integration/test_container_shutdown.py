"""Container stop and real-broker redelivery at Content processing boundaries."""

import asyncio
import json
import os
import time
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import aio_pika
import pytest
import yaml
from sqlalchemy import select

from crawler_content.application.persistence import ContentPersistence
from crawler_content.application.processing import ContentProcessor, ProcessingResult
from crawler_content.domain.extraction import extract_html
from crawler_content.domain.types import ExtractionLimits
from crawler_content.models import OutboxEvent, ProcessedEvent
from crawler_content.search.client import SearchClient
from crawler_content.search.projection import SearchProjection
from crawler_content.settings import ContentSettings
from crawler_content.storage import ObjectStorage

from . import test_broker_delivery, test_persistence, test_search_client, test_storage

broker_channel = test_broker_delivery.broker_channel
defined_content_topology = test_broker_delivery.defined_content_topology
isolated_search_index = test_search_client.isolated_search_index
storage_bucket = test_storage.storage_bucket
sessions = test_persistence.sessions
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HARNESS = r"""
import asyncio, os
import uvicorn
from crawler_content.app import create_managed_app
from crawler_content.application.processing import ContentProcessor
if os.environ["CONTENT_TEST_STOP_BOUNDARY"] == "blocked_close":
    import crawler_content.app as app_module
    from aio_pika.robust_connection import RobustConnection
    app_module._DRAIN_TIMEOUT_SECONDS = 0.05
    app_module._CANCEL_TIMEOUT_SECONDS = 0.05
    app_module._CLEANUP_TIMEOUT_SECONDS = 0.1
    async def blocked_close(self, *args, **kwargs):
        print("S9_RABBIT_CLEANUP_STUCK", flush=True)
        while True:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                print("S9_RABBIT_CLEANUP_CANCELLED", flush=True)
    RobustConnection.close = blocked_close
original = ContentProcessor.process
async def hooked(self, event):
    if os.environ["CONTENT_TEST_STOP_BOUNDARY"] == "after":
        result = await original(self, event)
    print("S9_BOUNDARY_REACHED", flush=True)
    while True:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            print("S9_DELIVERY_CANCELLED", flush=True)
            continue
ContentProcessor.process = hooked
uvicorn.run(create_managed_app(), host="0.0.0.0", port=8000)
"""


def host_url(url, host):
    parts = urlsplit(url)
    address = parts.netloc.rsplit("@", 1)
    auth = address[0] + "@" if len(address) == 2 else ""
    return urlunsplit((parts.scheme, auth + host + ":" + str(parts.port), parts.path, parts.query, parts.fragment))


async def docker(*args, env=None, timeout=30):
    process = await asyncio.create_subprocess_exec(
        "docker", *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, env=env,
    )
    stdout, stderr = await asyncio.wait_for(process.communicate(), timeout)
    assert process.returncode == 0, stderr.decode(errors="replace")
    return stdout.decode(errors="replace") + stderr.decode(errors="replace")


async def container_ip(name):
    return (await docker("inspect", name, "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}" )).strip()


@pytest.mark.parametrize("boundary", ["before", "after", "blocked_close"])
async def test_container_stop_redelivers_and_processing_is_idempotent(
    boundary, isolated_database, isolated_search_index, storage_bucket, defined_content_topology,
    broker_channel, sessions,
):
    image = os.environ.get("CONTENT_TEST_SHUTDOWN_IMAGE")
    if not image:
        pytest.skip("Set CONTENT_TEST_SHUTDOWN_IMAGE to the isolated test image")
    assert image == "content-s9-shutdown-test:latest"
    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    s3, bucket, endpoint, access, secret = storage_bucket
    item = test_persistence.page_event().model_copy(update={"content_ref": uuid4().hex})
    await s3.put_object(Bucket=bucket, Key=item.content_ref, Body=b"<title>Title</title><p>Content body</p>")
    pg, rabbit, es, minio = await asyncio.gather(*(container_ip(name) for name in (
        "content-pv1-isolated", "content-pv1-rabbit-test", "content-pv1-es", "content-pv1-minio")))
    db = host_url(isolated_database, pg).replace(":55439/", ":5432/")
    broker = host_url(os.environ["CONTENT_TEST_RABBITMQ_URL"], rabbit).replace(":15673/", ":5672/")
    environment = os.environ.copy()
    environment.update({
        "DATABASE_URL": db, "RABBITMQ_URL": broker, "ELASTICSEARCH_URL": f"http://{es}:9200",
        "ELASTICSEARCH_INDEX": index, "ELASTICSEARCH_INDEX_UUID": index_uuid,
        "OBJECT_STORAGE_ENDPOINT": f"http://{minio}:9000", "OBJECT_STORAGE_ACCESS_KEY": access,
        "OBJECT_STORAGE_SECRET_KEY": secret, "OBJECT_STORAGE_BUCKET": bucket,
        "CONTENT_TEST_STOP_BOUNDARY": boundary,
    })
    name = "content-s9-shutdown-" + uuid4().hex
    keys = ("DATABASE_URL", "RABBITMQ_URL", "ELASTICSEARCH_URL", "ELASTICSEARCH_INDEX",
            "ELASTICSEARCH_INDEX_UUID", "OBJECT_STORAGE_ENDPOINT", "OBJECT_STORAGE_ACCESS_KEY",
            "OBJECT_STORAGE_SECRET_KEY", "OBJECT_STORAGE_BUCKET", "CONTENT_TEST_STOP_BOUNDARY")
    run_args = [arg for key in keys for arg in ("-e", key)]
    exchanges, queues = defined_content_topology
    before_ids = None
    try:
        await docker("run", "-d", "--name", name, *run_args, image, "python", "-c", HARNESS, env=environment)

        async def wait_for_log(marker):
            while marker not in await docker("logs", name):
                await asyncio.sleep(0.1)

        await asyncio.wait_for(wait_for_log("Application startup complete"), 30)
        await exchanges["crawler.topic"].publish(
            aio_pika.Message(item.model_dump_json().encode(), message_id=str(item.event_id)), "page.fetched")
        await asyncio.wait_for(wait_for_log("S9_BOUNDARY_REACHED"), 20)
        if boundary == "after":
            async with sessions() as session:
                before_ids = set(await session.scalars(select(OutboxEvent.event_id).where(
                    OutboxEvent.payload["url_id"].astext == str(item.url_id))))
                assert len(before_ids) == 2
        started = time.monotonic()
        await docker("stop", "--time", "2", name)
        assert time.monotonic() - started < 8
        logs = await docker("logs", name)
        assert "Shutting down" in logs
        if boundary == "blocked_close":
            assert "S9_DELIVERY_CANCELLED" in logs
            assert "S9_RABBIT_CLEANUP_STUCK" in logs
            assert "S9_RABBIT_CLEANUP_CANCELLED" in logs
        assert (await docker("inspect", name, "--format", "{{.State.ExitCode}}" )).strip() == "137"
        message = await queues["page.fetched.content.queue"].get(timeout=10)
        assert message.redelivered and message.message_id == str(item.event_id)
        assert message.body == item.model_dump_json().encode()
        settings = ContentSettings(database_url=isolated_database, rabbitmq_url=os.environ["CONTENT_TEST_RABBITMQ_URL"],
                                   elasticsearch_url=os.environ["CONTENT_TEST_ELASTICSEARCH_URL"],
                                   object_storage_endpoint=endpoint, object_storage_access_key=access,
                                   object_storage_secret_key=secret, object_storage_bucket=bucket)
        async def extract(body, content_type, url):
            return extract_html(body, url, content_type, ExtractionLimits())
        async with ObjectStorage(settings) as storage:
            persistence = ContentPersistence(sessions)
            processor = ContentProcessor(persistence, storage, SearchProjection(persistence, SearchClient(client, index)),
                                         extract, 50)
            assert await processor.process(item) == ProcessingResult.COMPLETED
        await message.ack()
        async with sessions() as session:
            ids = set(await session.scalars(select(OutboxEvent.event_id).where(
                OutboxEvent.payload["url_id"].astext == str(item.url_id))))
            ledger = (await session.scalars(select(ProcessedEvent).where(ProcessedEvent.event_id == item.event_id))).all()
            assert len(ids) == 2 and len(ledger) == 1
            if before_ids is not None:
                assert ids == before_ids
    finally:
        await docker("rm", "-f", name)


@pytest.mark.asyncio
async def test_compose_full_deadline_stuck_processing_and_broker_cleanup(
    tmp_path, isolated_database, isolated_search_index, storage_bucket, defined_content_topology, sessions,
):
    image = os.environ.get("CONTENT_TEST_SHUTDOWN_IMAGE")
    if not image:
        pytest.skip("Set CONTENT_TEST_SHUTDOWN_IMAGE to the isolated test image")
    assert image == "content-s9-shutdown-test:latest"
    source = Path(__file__).resolve().parents[4] / "docker-compose.yml"
    grace = yaml.safe_load(source.read_text(encoding="utf-8"))["services"]["content"]["stop_grace_period"]
    assert grace == "60s"
    client, index = isolated_search_index
    await SearchClient(client, index).ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    s3, bucket, endpoint, access, secret = storage_bucket
    item = test_persistence.page_event().model_copy(update={"content_ref": uuid4().hex})
    await s3.put_object(Bucket=bucket, Key=item.content_ref, Body=b"<title>Title</title><p>Content body</p>")
    pg, rabbit, es, minio = await asyncio.gather(*(container_ip(name) for name in (
        "content-pv1-isolated", "content-pv1-rabbit-test", "content-pv1-es", "content-pv1-minio")))
    environment = os.environ.copy()
    environment.update({
        "S9_DATABASE_URL": host_url(isolated_database, pg).replace(":55439/", ":5432/"),
        "S9_RABBITMQ_URL": host_url(os.environ["CONTENT_TEST_RABBITMQ_URL"], rabbit).replace(":15673/", ":5672/"),
        "S9_ELASTICSEARCH_URL": f"http://{es}:9200", "S9_ELASTICSEARCH_INDEX": index,
        "S9_ELASTICSEARCH_INDEX_UUID": index_uuid, "S9_OBJECT_STORAGE_ENDPOINT": f"http://{minio}:9000",
        "S9_OBJECT_STORAGE_ACCESS_KEY": access, "S9_OBJECT_STORAGE_SECRET_KEY": secret,
        "S9_OBJECT_STORAGE_BUCKET": bucket,
    })
    keys = ("DATABASE_URL", "RABBITMQ_URL", "ELASTICSEARCH_URL", "ELASTICSEARCH_INDEX",
            "ELASTICSEARCH_INDEX_UUID", "OBJECT_STORAGE_ENDPOINT", "OBJECT_STORAGE_ACCESS_KEY",
            "OBJECT_STORAGE_SECRET_KEY", "OBJECT_STORAGE_BUCKET")
    (tmp_path / "sitecustomize.py").write_text(
        r'''
import asyncio
from aio_pika.robust_connection import RobustConnection
from crawler_content.application.processing import ContentProcessor

async def blocked_close(self, *args, **kwargs):
    print("S9_RABBIT_CLEANUP_STUCK", flush=True)
    while True:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            print("S9_RABBIT_CLEANUP_CANCELLED", flush=True)

original = ContentProcessor.process
async def blocked_after_commit(self, event):
    await original(self, event)
    print("S9_RESULT_COMMITTED", flush=True)
    while True:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            print("S9_DELIVERY_CANCELLED", flush=True)

RobustConnection.close = blocked_close
ContentProcessor.process = blocked_after_commit
''', encoding="utf-8",
    )
    project = "content-s9-deadline-" + uuid4().hex
    config = {"services": {"content": {
        "image": image, "pull_policy": "never", "network_mode": "bridge",
        "stop_grace_period": grace,
        "environment": {**{key: "${S9_" + key + "}" for key in keys}, "PYTHONPATH": "/testhooks"},
        "volumes": [{"type": "bind", "source": str(tmp_path), "target": "/testhooks", "read_only": True}],
    }}}
    compose_file = tmp_path / "compose.json"
    compose_file.write_text(json.dumps(config), encoding="utf-8")
    command = ("compose", "--project-name", project, "--file", str(compose_file))
    exchanges, queues = defined_content_topology
    container = None
    try:
        await docker(*command, "up", "-d", "--no-deps", "content", env=environment)
        container = (await docker(*command, "ps", "-q", "content", env=environment)).strip()
        assert container
        assert (await docker("inspect", container, "--format", "{{.Config.StopTimeout}}" )).strip() == "60"
        assert (await docker("inspect", container, "--format", "{{json .Config.Cmd}}" )).strip().startswith(
            '["uvicorn","crawler_content.app:create_managed_app"')

        async def wait_for_log(marker):
            while marker not in await docker("logs", container):
                await asyncio.sleep(0.1)

        await asyncio.wait_for(wait_for_log("Application startup complete"), 30)
        await exchanges["crawler.topic"].publish(
            aio_pika.Message(item.model_dump_json().encode(), message_id=str(item.event_id)), "page.fetched")
        await asyncio.wait_for(wait_for_log("S9_RESULT_COMMITTED"), 30)
        async with sessions() as session:
            before = set(await session.scalars(select(OutboxEvent.event_id).where(
                OutboxEvent.payload["url_id"].astext == str(item.url_id))))
            assert len(before) == 2
            ledger_before = (await session.scalars(select(ProcessedEvent).where(
                ProcessedEvent.event_id == item.event_id))).all()
            assert len(ledger_before) == 1
        started = time.monotonic()
        await docker(*command, "stop", "content", env=environment, timeout=90)
        elapsed = time.monotonic() - started
        assert 55 <= elapsed < 80
        logs = await docker("logs", container)
        for marker in ("Shutting down", "S9_DELIVERY_CANCELLED", "S9_RABBIT_CLEANUP_STUCK",
                       "S9_RABBIT_CLEANUP_CANCELLED"):
            assert marker in logs
        assert (await docker("inspect", container, "--format", "{{.State.ExitCode}}" )).strip() == "137"
        message = await queues["page.fetched.content.queue"].get(timeout=10)
        assert message.redelivered and message.message_id == str(item.event_id)
        assert message.body == item.model_dump_json().encode()
        settings = ContentSettings(database_url=isolated_database, rabbitmq_url=os.environ["CONTENT_TEST_RABBITMQ_URL"],
                                   elasticsearch_url=os.environ["CONTENT_TEST_ELASTICSEARCH_URL"],
                                   object_storage_endpoint=endpoint, object_storage_access_key=access,
                                   object_storage_secret_key=secret, object_storage_bucket=bucket)

        async def extract(body, content_type, url):
            return extract_html(body, url, content_type, ExtractionLimits())

        async with ObjectStorage(settings) as storage:
            persistence = ContentPersistence(sessions)
            processor = ContentProcessor(persistence, storage, SearchProjection(persistence, SearchClient(client, index)),
                                         extract, 50)
            assert await processor.process(item) == ProcessingResult.COMPLETED
        await message.ack()
        async with sessions() as session:
            after = set(await session.scalars(select(OutboxEvent.event_id).where(
                OutboxEvent.payload["url_id"].astext == str(item.url_id))))
            ledger_after = (await session.scalars(select(ProcessedEvent).where(
                ProcessedEvent.event_id == item.event_id))).all()
            assert after == before and len(ledger_after) == 1 and ledger_after[0].id == ledger_before[0].id
    finally:
        await docker(*command, "down", "--remove-orphans", env=environment, timeout=90)
