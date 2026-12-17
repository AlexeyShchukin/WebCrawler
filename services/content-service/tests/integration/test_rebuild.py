"""Rebuild indexed pages into a dedicated Elasticsearch index."""

import os
from uuid import uuid4

import pytest
import pytest_asyncio
from crawler_contracts import PageFetchedEvent
from elasticsearch import AsyncElasticsearch
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.types import ExtractedPage, KeywordScore
from crawler_content.search.rebuild import RebuildError, _run, rebuild, validate_rebuild

from . import test_broker_delivery, test_storage

storage_bucket = test_storage.storage_bucket
broker_channel = test_broker_delivery.broker_channel

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest.mark.parametrize("window,accepted", [(9999, False), (10000, True), (10001, True), (None, True)])
async def test_rebuild_target_result_window_matches_startup(rebuild_sessions, window, accepted):
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target, template = "content-test-" + uuid4().hex, "content-template-" + uuid4().hex
    try:
        if window is not None:
            await client.indices.put_index_template(name=template, index_patterns=[target], priority=500,
                                                    template={"settings": {"index.max_result_window": window}})
        if accepted:
            assert await rebuild(rebuild_sessions, client, target, "absent-active", create_only=True) == 0
            from crawler_content.search.client import SearchClient
            identity = (await client.indices.get_settings(index=target, flat_settings=True))[target]["settings"]["index.uuid"]
            await SearchClient(client, target).validate_deployment_index(identity)
        else:
            with pytest.raises(RebuildError):
                await rebuild(rebuild_sessions, client, target, "absent-active", create_only=True)
            assert (await client.count(index=target))["count"] == 0
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.options(ignore_status=404).indices.delete_index_template(name=template)
        await client.close()


async def test_rebuild_rechecks_result_window_before_success(rebuild_sessions, monkeypatch):
    from crawler_content.search import rebuild as module

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    original = module.validate_rebuild
    try:
        monkeypatch.setenv("DATABASE_URL", rebuild_sessions.kw["bind"].url.render_as_string(hide_password=False))
        monkeypatch.setenv("ELASTICSEARCH_URL", os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
        monkeypatch.setenv("ELASTICSEARCH_INDEX", "absent-active")

        async def change_window(*args, **kwargs):
            result = await original(*args, **kwargs)
            await client.indices.put_settings(index=target, settings={"index.max_result_window": 9999})
            return result

        monkeypatch.setattr(module, "validate_rebuild", change_window)
        with pytest.raises(RebuildError, match="incompatible"):
            await _run(target, 100, None, None, None, create_only=True)
        with pytest.raises(RebuildError, match="incompatible"):
            await rebuild(rebuild_sessions, client, target, "absent-active")
        assert (await client.count(index=target))["count"] == 0
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


@pytest.mark.parametrize("mixed", [False, True])
async def test_validation_termless_and_mixed_corpora(rebuild_sessions, mixed):
    from dataclasses import replace

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(rebuild_sessions)
        empty = await persistence.prepare(page_event(), replace(extracted(), title="...", text="!!!"), ())
        await persistence.complete(empty.page_id, empty.fetch_attempt, projection_version=empty.projection_version)
        if mixed:
            searchable = await persistence.prepare(page_event(), extracted(), ())
            await persistence.complete(searchable.page_id, searchable.fetch_attempt,
                                       projection_version=searchable.projection_version)
        else:
            other = await persistence.prepare(page_event(), replace(extracted(), title="", text=""), ())
            await persistence.complete(other.page_id, other.fetch_attempt, projection_version=other.projection_version)
        assert await rebuild(rebuild_sessions, client, target, "nonexistent-active") == 2
        if mixed:
            with pytest.raises(RebuildError):
                await validate_rebuild(rebuild_sessions, client, target, empty.page_id, "text", "text body")
            assert await validate_rebuild(rebuild_sessions, client, target, searchable.page_id,
                                          "text", "text body") == 2
        else:
            assert await validate_rebuild(rebuild_sessions, client, target, empty.page_id,
                                          "text", "text body") == 2
            for page in (empty, other):
                document = await client.get(index=target, id=str(page.page_id))
                assert document["_id"] == str(page.page_id)
                assert document["_version"] == page.projection_version
                assert document["_source"] == {
                    "page_id": str(page.page_id), "crawl_id": str(page.crawl_id), "url": page.url,
                    "title": page.title, "text": page.text, "keywords": [],
                }
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


async def test_validation_does_not_treat_keyword_terms_as_termless(rebuild_sessions):
    from dataclasses import replace

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(rebuild_sessions)
        page = await persistence.prepare(page_event(), replace(extracted(), title="...", text="!!!"),
                                         (KeywordScore("punctuation", 1.0),))
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        await rebuild(rebuild_sessions, client, target, "nonexistent-active")
        with pytest.raises(RebuildError, match="did not match"):
            await validate_rebuild(rebuild_sessions, client, target, page.page_id, "absent", "absent phrase")
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


@pytest.mark.parametrize("corruption", ["timeout", "failed_shard", "partial_shard", "partial_total"])
async def test_termless_validation_rejects_partial_global_search(rebuild_sessions, corruption):
    from dataclasses import replace

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex

    class PartialSearchClient:
        def __init__(self):
            self.searches = 0

        def __getattr__(self, name):
            return getattr(client, name)

        async def search(self, **kwargs):
            response = await client.search(**kwargs)
            response = response.body
            self.searches += 1
            if self.searches == 3:
                if corruption == "timeout":
                    response["timed_out"] = True
                elif corruption == "failed_shard":
                    response["_shards"]["failed"] = 1
                elif corruption == "partial_shard":
                    response["_shards"]["successful"] = 0
                else:
                    response["hits"]["total"]["relation"] = "gte"
            return response

    try:
        persistence = ContentPersistence(rebuild_sessions)
        page = await persistence.prepare(page_event(), replace(extracted(), title="...", text="!!!"), ())
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        await rebuild(rebuild_sessions, client, target, "nonexistent-active")
        wrapped = PartialSearchClient()
        with pytest.raises(RebuildError):
            await validate_rebuild(rebuild_sessions, wrapped, target, page.page_id, "absent", "absent phrase")
        assert wrapped.searches == 3
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


@pytest.mark.parametrize("setting", ["default_pipeline", "final_pipeline"])
async def test_rebuild_refuses_template_pipeline_before_bulk(rebuild_sessions, setting):
    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    pipeline, template = target + "-pipeline", target + "-template"
    try:
        persistence = ContentPersistence(rebuild_sessions)
        page = await persistence.prepare(page_event(), extracted(), ())
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        await client.ingest.put_pipeline(id=pipeline, processors=[{"set": {"field": "title", "value": "changed"}}])
        await client.indices.put_index_template(name=template, index_patterns=[target], priority=500,
                                                template={"settings": {"index." + setting: pipeline}})
        with pytest.raises(RebuildError, match="incompatible"):
            await rebuild(rebuild_sessions, client, target, "nonexistent-active")
        assert await client.indices.exists(index=target)
        assert not await client.exists(index=target, id=str(page.page_id))
    finally:
        await client.options(ignore_status=404).indices.delete_index_template(name=template)
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.options(ignore_status=404).ingest.delete_pipeline(id=pipeline)
        await client.close()


@pytest.mark.parametrize("field,value", [
    ("_index", "wrong"), ("_id", None), ("_version", None), ("_version", 0), ("result", "noop"),
])
async def test_rebuild_refuses_invalid_bulk_success(rebuild_sessions, field, value):
    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex

    class InvalidReceiptClient:
        indices = client.indices

        async def bulk(self, *, index, operations):
            response = await client.bulk(index=index, operations=operations)
            receipt = response["items"][0]["index"]
            if value is None:
                del receipt[field]
            else:
                receipt[field] = value
            return response

    try:
        persistence = ContentPersistence(rebuild_sessions)
        page = await persistence.prepare(page_event(), extracted(), ())
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        with pytest.raises(RebuildError, match="bulk item"):
            await rebuild(rebuild_sessions, InvalidReceiptClient(), target, "nonexistent-active")
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


async def test_rebuild_matches_online_projection_version_and_all_fields(rebuild_sessions):
    from crawler_content.search.client import SearchClient
    from crawler_content.search.projection import SearchProjection

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    online_index = "content-online-" + uuid4().hex
    target = "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(rebuild_sessions)
        event = page_event()
        page = await persistence.prepare(event, extracted(), (KeywordScore("alpha", 0.9), KeywordScore("beta", 0.2)))
        assert page.projection_version > page.fetch_attempt
        online = SearchClient(client, online_index)
        await online.ensure_index()
        token = await SearchProjection(persistence, online).upsert(page)
        await persistence.complete(token.page_id, token.fetch_attempt, projection_version=token.projection_version)
        assert await rebuild(rebuild_sessions, client, target, online_index) == 1
        before = await client.get(index=online_index, id=str(page.page_id))
        after = await client.get(index=target, id=str(page.page_id))
        assert before["_id"] == after["_id"] == str(page.page_id)
        assert before["_version"] == after["_version"] == page.projection_version
        assert before["_source"] == after["_source"] == {
            "page_id": str(page.page_id), "crawl_id": str(page.crawl_id), "url": page.url,
            "title": page.title, "text": page.text, "keywords": ["alpha", "beta"],
        }
        assert await validate_rebuild(rebuild_sessions, client, target, page.page_id, "text", "text body") == 1
    finally:
        for index in (online_index, target):
            await client.options(ignore_status=404).indices.delete(index=index)
        await client.close()


async def test_rebuild_paginates_and_can_repeat(rebuild_sessions, monkeypatch):
    sessions = rebuild_sessions
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(sessions)
        pages = []
        for index in range(3):
            event = PageFetchedEvent(crawl_id=uuid4(), url_id=uuid4(), fetch_attempt=1,
                                     final_url=f"https://example.test/{index}", http_status=200,
                                     content_type="text/html", content_ref="object")
            extracted = ExtractedPage(title="title", text="some searchable text", canonical_url=None,
                                      links=(), title_truncated=False, text_truncated=False,
                                      links_truncated=False)
            page = await persistence.prepare(event, extracted, (KeywordScore("searchable", 0.5),))
            if index < 2:
                await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
                pages.append(page)
        for _ in range(2):
            assert await rebuild(sessions, client, target, "nonexistent-active", 1) == 2
        for page in pages:
            result = await client.get(index=target, id=str(page.page_id))
            assert result["_version"] == page.projection_version
            assert result["_source"]["text"] == "some searchable text"
            assert result["_source"]["keywords"] == ["searchable"]
        assert await validate_rebuild(sessions, client, target, pages[0].page_id, "searchable",
                                      "some searchable text") == 2
        monkeypatch.setenv("DATABASE_URL", sessions.kw["bind"].url.render_as_string(hide_password=False))
        monkeypatch.setenv("ELASTICSEARCH_URL", os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL",
                                                             "http://127.0.0.1:9200"))
        monkeypatch.setenv("ELASTICSEARCH_INDEX", "nonexistent-active")
        result = await _run(target, 1, pages[0].page_id, "searchable", "some searchable text")
        assert result.count == 2 and result.index_name == target
        assert result.index_uuid == (await client.indices.get_settings(index=target, flat_settings=True))[
            target]["settings"]["index.uuid"]
        with pytest.raises(RebuildError, match="query"):
            await validate_rebuild(sessions, client, target, pages[0].page_id, "searchable", "absent phrase")
        await client.index(index=target, id=str(pages[0].page_id), document={"title": "wrong"})
        with pytest.raises(RebuildError, match="document"):
            await validate_rebuild(sessions, client, target, pages[0].page_id, "searchable",
                                   "some searchable text")
        await client.index(index=target, id=str(uuid4()), document={"title": "extra"})
        with pytest.raises(RebuildError, match="count"):
            await validate_rebuild(sessions, client, target, pages[0].page_id, "searchable",
                                   "some searchable text")
        with pytest.raises(ValueError):
            await rebuild(sessions, client, target, target, 1)
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


async def test_rebuild_requires_active_name_to_protect_existing_index(rebuild_sessions, monkeypatch):
    from sqlalchemy import select

    from crawler_content.models import Page

    sessions = rebuild_sessions
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    active, fresh = "content-test-" + uuid4().hex, "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(sessions)
        event = PageFetchedEvent(crawl_id=uuid4(), url_id=uuid4(), fetch_attempt=1,
                                 final_url="https://example.test/", http_status=200,
                                 content_type="text/html", content_ref="object")
        page = await persistence.prepare(event, ExtractedPage(
            title="original", text="searchable body", canonical_url=None, links=(),
            title_truncated=False, text_truncated=False, links_truncated=False), ())
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        assert await rebuild(sessions, client, active, "absent-active", create_only=True) == 1
        await client.indices.refresh(index=active)
        identity = (await client.indices.get_settings(index=active, flat_settings=True))[active]["settings"]["index.uuid"]
        before = (await client.get(index=active, id=str(page.page_id))).body
        count = (await client.count(index=active))["count"]
        async with persistence.maintenance([page.page_id]) as session:
            row = await session.scalar(select(Page).where(Page.id == page.page_id))
            row.title = "corrected"
        monkeypatch.setenv("DATABASE_URL", sessions.kw["bind"].url.render_as_string(hide_password=False))
        monkeypatch.setenv("ELASTICSEARCH_URL", os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
        for configured in (None, active):
            if configured is None:
                monkeypatch.delenv("ELASTICSEARCH_INDEX", raising=False)
            else:
                monkeypatch.setenv("ELASTICSEARCH_INDEX", configured)
            with pytest.raises((RebuildError, ValueError)):
                await _run(active, 100, page.page_id, "searchable", "searchable body")
            assert (await client.indices.get_settings(index=active, flat_settings=True))[active]["settings"]["index.uuid"] == identity
            assert (await client.get(index=active, id=str(page.page_id))).body == before
            assert (await client.count(index=active))["count"] == count
        monkeypatch.setenv("ELASTICSEARCH_INDEX", "absent-active")
        result = await _run(fresh, 100, page.page_id, "searchable", "searchable body", create_only=True)
        assert result.count == 1
        assert (await client.get(index=fresh, id=str(page.page_id)))["_source"]["title"] == "corrected"
    finally:
        for name in (active, fresh):
            await client.options(ignore_status=404).indices.delete(index=name)
        await client.close()


async def test_existing_unowned_target_rejected(isolated_database):
    engine = create_async_engine(isolated_database)
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        await client.indices.create(index=target)
        with pytest.raises(RebuildError):
            await rebuild(async_sessionmaker(engine), client, target, "nonexistent-active")
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()
        await engine.dispose()

async def test_target_under_active_alias_is_rejected(isolated_database):
    engine = create_async_engine(isolated_database)
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    alias = "content-alias-" + uuid4().hex
    try:
        await client.indices.create(index=target, aliases={alias: {}})
        with pytest.raises(RebuildError):
            await rebuild(async_sessionmaker(engine), client, target, alias)
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()
        await engine.dispose()


async def test_migration_rejects_existing_alias_stream_and_active_targets(isolated_database):
    from crawler_content.search.rebuild import prepare_target

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    base = "content-test-" + uuid4().hex
    index, alias, stream = base + "-index", base + "-alias", base + "-stream"
    template = base + "-template"
    try:
        await client.indices.create(index=index, aliases={alias: {}})
        await client.indices.put_index_template(name=template, index_patterns=[stream], priority=500,
                                                data_stream={}, template={"mappings": {"properties": {
                                                    "@timestamp": {"type": "date"}}}})
        await client.indices.create_data_stream(name=stream)
        with pytest.raises(RebuildError):
            await prepare_target(client, index, "nonexistent-active", create_only=True)
        with pytest.raises(RebuildError):
            await prepare_target(client, alias, "nonexistent-active", create_only=True)
        with pytest.raises(RebuildError):
            await prepare_target(client, stream, "nonexistent-active", create_only=True)
        with pytest.raises(ValueError):
            await prepare_target(client, index, index, create_only=True)
        with pytest.raises(RebuildError):
            await prepare_target(client, index, alias, create_only=True)
    finally:
        await client.options(ignore_status=404).indices.delete_data_stream(name=stream)
        await client.options(ignore_status=404).indices.delete_index_template(name=template)
        await client.options(ignore_status=404).indices.delete(index=index)
        await client.close()


async def test_migration_concurrent_create_has_one_winner():
    import asyncio

    from crawler_content.search.rebuild import prepare_target

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        outcomes = await asyncio.wait_for(asyncio.gather(*(
            prepare_target(client, target, "nonexistent-active", create_only=True) for _ in range(2)
        ), return_exceptions=True), 20)
        assert sum(outcome is None for outcome in outcomes) == 1
        assert sum(isinstance(outcome, RebuildError) for outcome in outcomes) == 1
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


async def test_migration_interrupted_run_requires_fresh_target(rebuild_sessions, monkeypatch):
    from crawler_content.search import rebuild as module

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    old, interrupted, fresh = ("content-test-" + uuid4().hex for _ in range(3))
    persistence = ContentPersistence(rebuild_sessions)
    try:
        event = page_event()
        page = await persistence.prepare(event, extracted(), ())
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        await client.indices.create(index=old)
        await client.index(index=old, id="retained", document={"title": "legacy"})
        before = await snapshot_tables(rebuild_sessions)
        monkeypatch.setenv("DATABASE_URL", rebuild_sessions.kw["bind"].url.render_as_string(hide_password=False))
        monkeypatch.setenv("ELASTICSEARCH_URL", os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL",
                                                             "http://127.0.0.1:9200"))
        monkeypatch.setenv("ELASTICSEARCH_INDEX", old)
        original_publish = module.publish_batch

        async def interrupt_after_write(*args):
            await original_publish(*args)
            raise RuntimeError("simulated interruption")

        monkeypatch.setattr(module, "publish_batch", interrupt_after_write)
        with pytest.raises(RuntimeError, match="simulated interruption"):
            await _run(interrupted, 1, page.page_id, "text", "text body", create_only=True)
        assert await client.exists(index=interrupted, id=str(page.page_id))
        monkeypatch.setattr(module, "publish_batch", original_publish)
        with pytest.raises(RebuildError):
            await _run(interrupted, 1, page.page_id, "text", "text body", create_only=True)
        assert (await _run(fresh, 1, page.page_id, "text", "text body", create_only=True)).count == 1
        assert (await client.get(index=old, id="retained"))["_source"] == {"title": "legacy"}
        assert await snapshot_tables(rebuild_sessions) == before
    finally:
        for index in (old, interrupted, fresh):
            await client.options(ignore_status=404).indices.delete(index=index)
        await client.close()


async def test_rebuild_refuses_replaced_index_after_validation(rebuild_sessions, monkeypatch):
    from crawler_content.search import rebuild as module

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    original_validate = module.validate_rebuild
    observed = []
    try:
        monkeypatch.setenv("DATABASE_URL", rebuild_sessions.kw["bind"].url.render_as_string(hide_password=False))
        monkeypatch.setenv("ELASTICSEARCH_URL", os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL",
                                                             "http://127.0.0.1:9200"))
        monkeypatch.setenv("ELASTICSEARCH_INDEX", "nonexistent-active")

        async def replace_after_validation(*args):
            count = await original_validate(*args)
            observed.append((await client.indices.get_settings(index=target, flat_settings=True))[
                target]["settings"]["index.uuid"])
            mapping = (await client.indices.get_mapping(index=target))[target]["mappings"]
            await client.indices.delete(index=target)
            await client.indices.create(index=target, mappings=mapping)
            assert (await client.indices.get_mapping(index=target))[target]["mappings"] == mapping
            return count

        monkeypatch.setattr(module, "validate_rebuild", replace_after_validation)
        with pytest.raises(RebuildError, match="changed during validation"):
            await _run(target, 100, None, None, None, create_only=True)
        current = (await client.indices.get_settings(index=target, flat_settings=True))[
            target]["settings"]["index.uuid"]
        assert observed[0] != current
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


# Each rebuild fixture uses a database migrated independently from the shared database.
@pytest_asyncio.fixture
async def rebuild_sessions(isolated_database):
    import asyncio
    import sys

    from sqlalchemy import text
    from sqlalchemy.engine import make_url

    name = "rebuild_test_" + uuid4().hex
    base = make_url(isolated_database)
    admin = create_async_engine(base.set(database="postgres"), isolation_level="AUTOCOMMIT")
    async with admin.connect() as connection:
        await connection.execute(text(f'CREATE DATABASE "{name}"'))
    test_url = base.set(database=name).render_as_string(hide_password=False)
    engine = create_async_engine(test_url)
    try:
        env = os.environ.copy()
        env["DATABASE_URL"] = test_url
        for args in (("-m", "alembic", "upgrade", "0002_outbox_retry_schedule"),
                     ("-m", "crawler_content.bootstrap"),
                     ("-m", "alembic", "upgrade", "head")):
            process = await asyncio.create_subprocess_exec(sys.executable, *args, env=env)
            if await process.wait() != 0:
                raise RuntimeError("Failed to migrate rebuild test database")
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()
        async with admin.connect() as connection:
            await connection.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
        await admin.dispose()


async def snapshot_tables(sessions):
    from sqlalchemy import select

    from crawler_content.models import (
        Keyword,
        OutboxEvent,
        Page,
        PageKeyword,
        ProcessedEvent,
    )

    result = {}
    async with sessions() as session:
        for model in (Page, Keyword, PageKeyword, ProcessedEvent, OutboxEvent):
            rows = (await session.execute(select(model.__table__))).mappings().all()
            result[model.__tablename__] = sorted((dict(row) for row in rows), key=repr)
    return result


@pytest.mark.parametrize("corrupt_legacy", [False, True])
async def test_migration_corrects_legacy_and_preserves_delivery_identity(
    rebuild_sessions, broker_channel, corrupt_legacy,
):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    import aio_pika
    from sqlalchemy import select, text

    from crawler_content.application.processing import (
        ContentProcessor,
        ProcessingResult,
    )
    from crawler_content.messaging.consumer import consumer_callback
    from crawler_content.models import Keyword, Page, PageKeyword
    from crawler_content.search.client import SearchClient
    from crawler_content.search.projection import SearchProjection

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    old, target, ahead = ("content-test-" + uuid4().hex for _ in range(3))
    persistence = ContentPersistence(rebuild_sessions)
    storage = SimpleNamespace(read=AsyncMock(return_value=b"original"))
    extractor = AsyncMock(return_value=extracted())
    try:
        legacy = SearchClient(client, old)
        await legacy.ensure_index()
        processor = ContentProcessor(persistence, storage, SearchProjection(persistence, legacy), extractor, 50)
        sample_event, corrected_event, pending_event = page_event(), page_event(), page_event()
        assert await processor.process(sample_event) == ProcessingResult.COMPLETED
        assert await processor.process(corrected_event) == ProcessingResult.COMPLETED
        sample = await persistence.load(sample_event)
        original = await persistence.load(corrected_event)
        async with persistence.maintenance([original.page_id]) as session:
            page = await session.get(Page, original.page_id)
            page.title = "Corrected searchable title"
            terms = (await session.execute(select(Keyword.id, Keyword.normalized_term)
                                           .join(PageKeyword).where(PageKeyword.page_id == page.id)
                                           .order_by(Keyword.normalized_term))).all()
            assert len(terms) >= 2
            await session.execute(text("""
                SELECT public.replace_page_keywords(:page, CAST(:ids AS uuid[]), CAST(:scores AS double precision[]))
            """), {"page": page.id, "ids": [row.id for row in terms],
                   "scores": [float(i + 1) for i in range(len(terms))]})
        corrected = await persistence.load(corrected_event)
        assert corrected.projection_version > original.projection_version
        assert corrected.fetch_attempt == original.fetch_attempt
        assert (corrected.page_id, corrected.crawl_id, corrected.url_id, corrected.source_event_id,
                corrected.url, corrected.http_status, corrected.content_type, corrected.content_ref, corrected.fetched_at) == (
            original.page_id, original.crawl_id, original.url_id, original.source_event_id,
            original.url, original.http_status, original.content_type, original.content_ref, original.fetched_at)
        assert [item.term for item in corrected.keywords] != [item.term for item in original.keywords]

        # Reconstruct a legacy index with the same IDs and versions; only the
        # non-sample text differs in the corruption variant.
        await client.indices.delete(index=old)
        await legacy.ensure_index()
        for page in (sample, corrected):
            document = {"page_id": str(page.page_id), "crawl_id": str(page.crawl_id), "url": page.url,
                        "title": page.title, "text": page.text, "keywords": [x.term for x in page.keywords]}
            if corrupt_legacy and page.page_id == corrected.page_id:
                document["text"] = "corrupt non-sample text"
            await client.index(index=old, id=str(page.page_id), document=document,
                               version=page.projection_version, version_type="external")
        old_documents = {str(page.page_id): (await client.get(index=old, id=str(page.page_id))).body
                         for page in (sample, corrected)}
        await client.indices.create(index=ahead)
        await client.index(index=ahead, id=str(corrected.page_id), document={"title": "ahead"},
                           version=corrected.projection_version + 100, version_type="external")
        ahead_document = (await client.get(index=ahead, id=str(corrected.page_id))).body
        pending = await persistence.prepare(pending_event, extracted(), (KeywordScore("pending", 1.0),))
        queue = await broker_channel.declare_queue(exclusive=True, auto_delete=True)
        for event in (corrected_event, pending_event):
            await broker_channel.default_exchange.publish(aio_pika.Message(
                event.model_dump_json().encode(), message_id=str(event.event_id),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT), routing_key=queue.name, mandatory=True)
        before = await snapshot_tables(rebuild_sessions)
        with pytest.raises(RebuildError):
            await rebuild(rebuild_sessions, client, ahead, old, create_only=True)
        assert (await client.get(index=ahead, id=str(corrected.page_id))).body == ahead_document
        assert await snapshot_tables(rebuild_sessions) == before
        assert await rebuild(rebuild_sessions, client, target, old, create_only=True) == 2
        assert await validate_rebuild(rebuild_sessions, client, target, sample.page_id, "text", "text body") == 2
        assert await snapshot_tables(rebuild_sessions) == before
        for page in (sample, corrected):
            assert (await client.get(index=old, id=str(page.page_id))).body == old_documents[str(page.page_id)]
        rebuilt = await client.get(index=target, id=str(corrected.page_id))
        assert rebuilt["_version"] == corrected.projection_version
        assert rebuilt["_source"] == {
            "page_id": str(corrected.page_id), "crawl_id": str(corrected.crawl_id), "url": corrected.url,
            "title": corrected.title, "text": corrected.text, "keywords": [item.term for item in corrected.keywords],
        }
        assert not await client.exists(index=target, id=str(pending.page_id))

        recovered = ContentProcessor(persistence, storage, SearchProjection(persistence, SearchClient(client, target)),
                                     extractor, 50)
        for event in (corrected_event, pending_event):
            delivery = await queue.get(timeout=5)
            assert delivery.body == event.model_dump_json().encode() and delivery.message_id == str(event.event_id)
            await consumer_callback(recovered, concurrency=1, requeue_delay=0)(delivery)
            assert delivery.processed
        assert await queue.get(fail=False, timeout=5) is None
        after = await snapshot_tables(rebuild_sessions)
        original_outbox = [row for row in before["outbox_events"]
                           if row["payload"]["url_id"] == str(corrected_event.url_id)]
        assert [row for row in after["outbox_events"]
                if row["payload"]["url_id"] == str(corrected_event.url_id)] == original_outbox
        assert len(original_outbox) == 2
        assert [row for row in after["processed_events"] if row["event_id"] == corrected_event.event_id] == [
            row for row in before["processed_events"] if row["event_id"] == corrected_event.event_id]
        assert await persistence.load(corrected_event) == corrected
        assert (await persistence.load(pending_event)).state == "indexed"
        assert sorted(row["routing_key"] for row in after["outbox_events"]
                      if row["payload"]["url_id"] == str(pending_event.url_id)) == [
            "links.extracted", "page.processed"]
        assert (await client.get(index=target, id=str(pending.page_id)))["_version"] == pending.projection_version
        assert storage.read.await_count == 2
    finally:
        for index in (old, target, ahead):
            await client.options(ignore_status=404).indices.delete(index=index)
        await client.close()


@pytest.mark.parametrize("identical", [False, True])
async def test_migration_conflict_after_creation_fails_or_replays(rebuild_sessions, monkeypatch, identical):
    import asyncio
    from unittest.mock import AsyncMock

    from crawler_content.search import rebuild as module

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    old, target = ("content-test-" + uuid4().hex for _ in range(2))
    persistence = ContentPersistence(rebuild_sessions)
    release, ready = asyncio.Event(), asyncio.Event()
    task = None
    try:
        page = await persistence.prepare(page_event(), extracted(), ())
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        await client.indices.create(index=old)
        await client.index(index=old, id="retained", document={"title": "legacy"})
        before = await snapshot_tables(rebuild_sessions)
        monkeypatch.setenv("DATABASE_URL", rebuild_sessions.kw["bind"].url.render_as_string(hide_password=False))
        monkeypatch.setenv("ELASTICSEARCH_URL", os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL",
                                                             "http://127.0.0.1:9200"))
        monkeypatch.setenv("ELASTICSEARCH_INDEX", old)
        original_publish = module.publish_batch
        validation = AsyncMock(wraps=module.validate_rebuild)
        monkeypatch.setattr(module, "validate_rebuild", validation)
        captured = []

        async def pause_before_bulk(es, target_name, actions):
            captured.extend(actions)
            ready.set()
            await asyncio.wait_for(release.wait(), 10)
            return await original_publish(es, target_name, actions)

        monkeypatch.setattr(module, "publish_batch", pause_before_bulk)
        task = asyncio.create_task(_run(target, 100, page.page_id, "text", "text body", create_only=True))
        await asyncio.wait_for(ready.wait(), 10)
        action = captured[0]
        seeded = dict(action["document"])
        if not identical:
            seeded["text"] = "conflicting content"
        await client.index(index=target, id=action["id"], document=seeded,
                           version=action["projection_version"], version_type="external")
        release.set()
        if identical:
            assert (await asyncio.wait_for(task, 10)).count == 1
            validation.assert_awaited_once()
        else:
            with pytest.raises(RebuildError, match="different document"):
                await asyncio.wait_for(task, 10)
            validation.assert_not_awaited()
        current = await client.get(index=target, id=action["id"])
        assert current["_source"] == seeded and current["_version"] == action["projection_version"]
        assert (await client.get(index=old, id="retained"))["_source"] == {"title": "legacy"}
        assert await snapshot_tables(rebuild_sessions) == before
    finally:
        release.set()
        if task is not None:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        for index in (old, target):
            await client.options(ignore_status=404).indices.delete(index=index)
        await client.close()


async def test_empty_rebuild_in_isolated_database(rebuild_sessions):
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        before = await snapshot_tables(rebuild_sessions)
        assert await rebuild(rebuild_sessions, client, target, "nonexistent-active") == 0
        assert await validate_rebuild(rebuild_sessions, client, target) == 0
        assert await snapshot_tables(rebuild_sessions) == before
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


async def test_partial_bulk_failure_can_repeat_without_database_changes(rebuild_sessions):
    from crawler_content.application.persistence import ContentPersistence

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    persistence = ContentPersistence(rebuild_sessions)
    try:
        pages = []
        for _ in range(2):
            page = await persistence.prepare(page_event(), extracted(), ())
            await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
            pages.append(page)
        before = await snapshot_tables(rebuild_sessions)

        class PartialFailure:
            indices = client.indices

            async def bulk(self, *, index, operations):
                result = await client.bulk(index=index, operations=operations[:2])
                return {"items": [result["items"][0],
                                  {"index": {"_id": operations[2]["index"]["_id"], "status": 400}}]}

        with pytest.raises(RebuildError, match="item"):
            await rebuild(rebuild_sessions, PartialFailure(), target, "nonexistent-active", 2)
        assert await snapshot_tables(rebuild_sessions) == before
        assert await rebuild(rebuild_sessions, client, target, "nonexistent-active", 2) == 2
        for page in pages:
            document = await client.get(index=target, id=str(page.page_id))
            assert document["_version"] == page.projection_version
            assert document["_source"]["text"] == page.text
        assert await snapshot_tables(rebuild_sessions) == before
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()


async def test_rebuild_after_snapshot_and_original_index_loss(
        rebuild_sessions, storage_bucket, broker_channel, monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    import aio_pika
    from sqlalchemy import select

    from crawler_content.application.persistence import ContentPersistence
    from crawler_content.application.processing import (
        ContentProcessor,
        ProcessingResult,
    )
    from crawler_content.messaging.consumer import consumer_callback
    from crawler_content.models import OutboxEvent, Page
    from crawler_content.schemas import SearchQuery
    from crawler_content.search.client import SearchClient
    from crawler_content.search.projection import SearchProjection
    from crawler_content.storage import ObjectStorage

    from .test_persistence import extracted, page_event
    from .test_processing_recovery import extract, settings

    s3, bucket, _, _, _ = storage_bucket
    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    original = "content-test-" + uuid4().hex
    target = "content-test-" + uuid4().hex
    persistence = ContentPersistence(rebuild_sessions)
    try:
        search = SearchClient(client, original)
        await search.ensure_index()
        events = [page_event().model_copy(update={"content_ref": uuid4().hex}) for _ in range(2)]
        async with ObjectStorage(settings(storage_bucket)) as storage:
            processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), extract, 50)
            for event in events:
                await s3.put_object(Bucket=bucket, Key=event.content_ref,
                                    Body=b"<title>Rebuild example</title><p>rarephrase sample text</p>")
                assert await processor.process(event) == ProcessingResult.COMPLETED
            pending_event = page_event()
            pending = await persistence.prepare(pending_event, extracted(), (KeywordScore("pending", 0.5),))
            await client.indices.refresh(index=original)
            queries = [SearchQuery(q="rarephrase"), SearchQuery(q='"rarephrase sample"')]
            original_results = [await search.search(query) for query in queries]
            queue = await broker_channel.declare_queue(exclusive=True, auto_delete=False)
            async def previous_consumer(message):
                raise AssertionError("Consumer should be stopped during rebuild")
            tag = await queue.consume(previous_consumer)
            await queue.cancel(tag)
            await broker_channel.default_exchange.publish(
                aio_pika.Message(pending_event.model_dump_json().encode(), message_id=str(pending_event.event_id)),
                routing_key=queue.name,
            )
            before = await snapshot_tables(rebuild_sessions)
            for event in events:
                await s3.delete_object(Bucket=bucket, Key=event.content_ref)
            await client.indices.delete(index=original)
            read = AsyncMock(side_effect=AssertionError("Unexpected object read"))
            connect = AsyncMock(side_effect=AssertionError("Unexpected broker connection"))
            monkeypatch.setattr(storage, "read", read)
            monkeypatch.setattr(aio_pika, "connect_robust", connect)
            assert await rebuild(rebuild_sessions, client, target, original, 1) == 2
            await client.indices.refresh(index=target)
            rebuilt_search = SearchClient(client, target)
            for query, expected in zip(queries, original_results, strict=True):
                actual = await rebuilt_search.search(query)
                assert [(x.page_id, x.title, x.url) for x in actual.items] == [
                    (x.page_id, x.title, x.url) for x in expected.items]
                assert actual.total == expected.total == 2
            for event in events:
                page = await persistence.load(event)
                doc = (await client.get(index=target, id=str(page.page_id)))["_source"]
                assert doc["text"] == page.text
                assert doc["keywords"] == [keyword.term for keyword in page.keywords]
            assert not (await client.exists(index=target, id=str(pending.page_id)))
            assert await snapshot_tables(rebuild_sessions) == before
            read.assert_not_awaited()
            connect.assert_not_awaited()
            restarted = ContentProcessor(persistence, storage, SearchProjection(persistence, rebuilt_search), extract, 50)
            completed = asyncio.Event()
            callback = consumer_callback(restarted, concurrency=1, requeue_delay=0)
            async def receive(message):
                await callback(message)
                completed.set()
            tag = await queue.consume(receive)
            await asyncio.wait_for(completed.wait(), timeout=10)
            await queue.cancel(tag)
            assert await queue.get(timeout=1, fail=False) is None
            read.assert_not_awaited()
            async with rebuild_sessions() as session:
                page = await session.get(Page, pending.page_id)
                assert page.processing_state == "indexed"
                outbox = (await session.scalars(select(OutboxEvent).where(
                    OutboxEvent.payload["url_id"].astext == str(pending_event.url_id)))).all()
                assert sorted(item.routing_key for item in outbox) == ["links.extracted", "page.processed"]
            assert await client.exists(index=target, id=str(pending.page_id))
    finally:
        for index in (original, target):
            await client.options(ignore_status=404).indices.delete(index=index)
        await client.close()


async def test_validation_rejects_equal_count_with_different_document_ids(rebuild_sessions):
    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(rebuild_sessions)
        pages = []
        for _ in range(2):
            page = await persistence.prepare(page_event(), extracted(), ())
            await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
            pages.append(page)
        await rebuild(rebuild_sessions, client, target, "nonexistent-active", 1)
        await client.delete(index=target, id=str(pages[1].page_id))
        await client.index(index=target, id=str(uuid4()), document={"title": "extra"})
        with pytest.raises(RebuildError, match="identity"):
            await validate_rebuild(rebuild_sessions, client, target, pages[0].page_id, "text", "text body")
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()

async def test_validation_rejects_non_sample_version_mismatch(rebuild_sessions):
    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(rebuild_sessions)
        pages = []
        for _ in range(2):
            page = await persistence.prepare(page_event(), extracted(), ())
            await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
            pages.append(page)
        await rebuild(rebuild_sessions, client, target, "nonexistent-active", 1)
        await client.update(index=target, id=str(pages[1].page_id), doc={"title": "different"})
        with pytest.raises(RebuildError, match="version"):
            await validate_rebuild(rebuild_sessions, client, target, pages[0].page_id, "text", "text body")
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()

async def test_rebuild_updates_changed_content_at_same_fetch_attempt(rebuild_sessions):
    from sqlalchemy import update

    from crawler_content.models import Page

    from .test_persistence import extracted, page_event

    client = AsyncElasticsearch(os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"))
    target = "content-test-" + uuid4().hex
    try:
        persistence = ContentPersistence(rebuild_sessions)
        page = await persistence.prepare(page_event(), extracted(), ())
        await persistence.complete(page.page_id, page.fetch_attempt, projection_version=page.projection_version)
        assert await rebuild(rebuild_sessions, client, target, "nonexistent-active") == 1
        original = (await client.get(index=target, id=str(page.page_id)))["_source"]
        async with rebuild_sessions.begin() as session:
            await session.execute(update(Page).where(Page.id == page.page_id).values(title="changed"))
        assert await rebuild(rebuild_sessions, client, target, "nonexistent-active") == 1
        updated = await client.get(index=target, id=str(page.page_id))
        assert updated["_source"]["title"] == "changed"
        assert updated["_source"] != original
        assert updated["_version"] > page.projection_version
    finally:
        await client.options(ignore_status=404).indices.delete(index=target)
        await client.close()
