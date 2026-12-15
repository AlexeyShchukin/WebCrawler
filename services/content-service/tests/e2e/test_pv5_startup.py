"""PV5 startup fencing on two real Content replicas and a disposable index."""

import asyncio
import os
from uuid import uuid4

import asyncpg
import pytest
from elasticsearch import AsyncElasticsearch
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_content.search.client import SearchClient
from crawler_content.search.rebuild import rebuild, validate_rebuild

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


async def docker(*args):
    process = await asyncio.create_subprocess_exec(
        "docker", *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(45):
            stdout, stderr = await process.communicate()
        assert process.returncode == 0, stderr.decode(errors="replace")
        return stdout.decode().strip()
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def compose(*args):
    return await docker("compose", "--project-name", "content-audit-e2e", "--env-file",
                        "../../.env.example", "-f", "tests/e2e/compose.yml", *args)


async def consumers():
    import json

    rows = json.loads(await compose("exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues",
                                    "--formatter=json", "name", "consumers"))
    return next(row["consumers"] for row in rows if row["name"] == "page.fetched.content.queue")


async def test_validated_index_identity_fences_each_deployed_replica():
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    target = "content-pv5-" + uuid4().hex
    alias = target + "-alias"
    names = []
    stopped = False
    event_id = uuid4()
    admin = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                  password="content-e2e-admin-only", database="content_db")
    engine = create_async_engine(
        "postgresql+asyncpg://content_e2e_admin:content-e2e-admin-only@127.0.0.1:25439/content_db"
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    es = AsyncElasticsearch(os.environ["CONTENT_TEST_ELASTICSEARCH_URL"], max_retries=0)

    async def launch(index, index_uuid):
        name = "content-pv5-replica-" + uuid4().hex
        names.append(name)
        await compose("run", "--detach", "--no-deps", "--name", name,
                      "-e", f"ELASTICSEARCH_INDEX={index}", "-e", f"ELASTICSEARCH_INDEX_UUID={index_uuid}",
                      "content", "uvicorn", "crawler_content.app:create_managed_app", "--factory",
                      "--host", "0.0.0.0", "--port", "8000")
        return name

    async def wait_exited(name):
        async with asyncio.timeout(35):
            while True:
                result = await docker("inspect", name, "--format", "{{.State.Status}} {{.State.ExitCode}}")
                if result.startswith("exited "):
                    assert result != "exited 0"
                    return
                await asyncio.sleep(0.1)

    try:
        await compose("stop", "content", "fetcher", "frontier")
        stopped = True
        assert await admin.fetchval("SELECT count(*) FROM pages") == 0
        assert await rebuild(sessions, es, target, "content-e2e-pages", create_only=True) == 0
        assert await validate_rebuild(sessions, es, target) == 0
        initial = (await es.indices.get_settings(index=target, flat_settings=True))[target]["settings"]["index.uuid"]
        await admin.execute(
            "INSERT INTO outbox_events(event_id,exchange_name,routing_key,payload,created_at,publish_attempts) "
            "VALUES($1,'crawler.topic','links.extracted','{}'::jsonb,now(),0)", event_id,
        )
        assert await consumers() == 0
        await es.indices.delete(index=target)
        lost = [await launch(target, initial) for _ in range(2)]
        await asyncio.gather(*(wait_exited(name) for name in lost))
        assert not await es.indices.exists(index=target)
        assert await consumers() == 0
        assert await admin.fetchval("SELECT published_at FROM outbox_events WHERE event_id=$1", event_id) is None

        await SearchClient(es, target).ensure_index()
        replacement = (await es.indices.get_settings(index=target, flat_settings=True))[target]["settings"]["index.uuid"]
        assert replacement != initial
        await es.indices.put_alias(index=target, name=alias)
        for configured_index, configured_uuid in ((target, initial), (target, ""), (alias, replacement)):
            replicas = [await launch(configured_index, configured_uuid) for _ in range(2)]
            await asyncio.gather(*(wait_exited(name) for name in replicas))
            assert await consumers() == 0
            assert await admin.fetchval("SELECT published_at FROM outbox_events WHERE event_id=$1", event_id) is None
        assert (await es.indices.get_settings(index=target, flat_settings=True))[target]["settings"]["index.uuid"] == replacement
        assert await validate_rebuild(sessions, es, target) == 0
        await admin.execute("DELETE FROM outbox_events WHERE event_id=$1", event_id)
        replicas = [await launch(target, replacement) for _ in range(2)]
        async with asyncio.timeout(45):
            while await consumers() != 2:
                await asyncio.sleep(0.2)
        for name in replicas:
            assert await docker("inspect", name, "--format", "{{.State.Running}}") == "true"
            assert await docker("exec", name, "python", "-c", "import os; print(os.environ['POSTGRES_USER'])") == "content_runtime"
            await docker("exec", name, "python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health',timeout=5)")
        runtime = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_runtime",
                                       password="content-e2e-runtime-only", database="content_db")
        try:
            row = await runtime.fetchrow("SELECT session_user, current_user, has_column_privilege(current_user, 'pages', 'projection_version', 'UPDATE') AS counter_update, has_table_privilege(current_user, 'page_keywords', 'INSERT,UPDATE,DELETE') AS child_dml")
            assert (row["session_user"], row["current_user"], row["counter_update"], row["child_dml"]) == (
                "content_runtime", "content_runtime", False, False,
            )
        finally:
            await runtime.close()
    finally:
        for name in names:
            await docker("rm", "-f", name)
        await admin.execute("DELETE FROM outbox_events WHERE event_id=$1", event_id)
        if await es.indices.exists(index=target):
            await es.indices.delete(index=target)
        await es.close()
        await engine.dispose()
        await admin.close()
        if stopped:
            await docker("start", "content-audit-e2e-frontier-1", "content-audit-e2e-fetcher-1", "content-audit-e2e-content-1")
            async with asyncio.timeout(60):
                for name in ("content-audit-e2e-frontier-1", "content-audit-e2e-fetcher-1", "content-audit-e2e-content-1"):
                    while await docker("inspect", name, "--format", "{{.State.Health.Status}}") != "healthy":
                        await asyncio.sleep(0.2)
