"""Elasticsearch 8.17 integration tests using isolated disposable indices."""

import asyncio
import os
import re
from uuid import uuid4

import pytest
import pytest_asyncio
from elasticsearch import (
    ApiError,
    AsyncElasticsearch,
    BadRequestError,
    ConnectionTimeout,
)

from crawler_content.search.client import IncompatibleMappingError, SearchClient
from crawler_content.search.mapping import search_index_mapping

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def isolated_search_index():
    index = "content-test-" + uuid4().hex
    endpoint = os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200")
    client = AsyncElasticsearch(endpoint, request_timeout=10, max_retries=0)
    try:
        yield client, index
    finally:
        try:
            if not re.fullmatch(r"content-test-[0-9a-f]{32}", index):
                raise RuntimeError("Refusing to delete an unverified test index")
            await client.options(ignore_status=404).indices.delete(index=index)
        finally:
            await client.close()


async def test_create_repeat_and_document_round_trip(isolated_search_index):
    client, index = isolated_search_index
    version = await client.info()
    assert version["version"]["number"] == "8.17.0"
    search = SearchClient(client, index)
    await search.ensure_index()
    await search.ensure_index()
    page_id, crawl_id = str(uuid4()), str(uuid4())
    url = "https://example.test/" + "😀" * 8192
    document = {"page_id": page_id, "crawl_id": crawl_id, "url": url,
                "title": "Example page", "text": "searchable words", "keywords": ["searchable"]}
    await client.index(index=index, id=page_id, document=document, refresh="wait_for")
    assert (await client.get(index=index, id=page_id))["_source"] == document
    assert (await client.search(index=index, query={"match": {"text": "searchable"}}))["hits"]["total"]["value"] == 1
    assert (await client.search(index=index, query={"exists": {"field": "url"}}))["hits"]["total"]["value"] == 0
    with pytest.raises(BadRequestError):
        await client.index(index=index, id=str(uuid4()), document={**document, "html": "raw"})


async def test_existing_incompatible_index_is_not_recreated(isolated_search_index):
    client, index = isolated_search_index
    mapping = search_index_mapping()
    mapping["properties"]["title"]["type"] = "keyword"
    del mapping["properties"]["title"]["analyzer"]
    await client.indices.create(index=index, mappings=mapping)
    page_id = str(uuid4())
    await client.index(index=index, id=page_id, document={"title": "preserve"})
    with pytest.raises(IncompatibleMappingError):
        await SearchClient(client, index).ensure_index()
    assert (await client.get(index=index, id=page_id))["_source"]["title"] == "preserve"


async def test_mapping_validation_checks_actual_result_window(isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    await client.indices.put_settings(index=index, settings={"index.max_result_window": 9999})
    with pytest.raises(IncompatibleMappingError, match="result window"):
        await search.validate_mapping()
    await client.indices.put_settings(index=index, settings={"index.max_result_window": 10001})
    await search.validate_mapping()


async def test_deployment_validation_rejects_alias_uuid_mismatch_and_deleted_index(isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    await search.validate_deployment_index(index_uuid)
    with pytest.raises(IncompatibleMappingError):
        await search.validate_deployment_index("different")
    alias = index + "-alias"
    await client.indices.put_alias(index=index, name=alias)
    with pytest.raises(IncompatibleMappingError):
        await SearchClient(client, alias).validate_deployment_index(index_uuid)
    await client.indices.delete(index=index)
    with pytest.raises(IncompatibleMappingError):
        await search.validate_deployment_index(index_uuid)
    assert not await client.indices.exists(index=index)


async def test_auto_creation_guard_and_deleted_target_race(isolated_search_index):
    client, index = isolated_search_index
    search = SearchClient(client, index)
    await search.ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    await search.validate_deployment_index(index_uuid)
    template = index + "-template"
    await client.indices.put_index_template(name=template, index_patterns=[index], allow_auto_create=True)
    try:
        with pytest.raises(IncompatibleMappingError, match="template"):
            await search.validate_deployment_index(index_uuid)
    finally:
        await client.indices.delete_index_template(name=template)
    validate = search.validate_pipelines

    async def delete_after_validation():
        await validate()
        await client.indices.delete(index=index)

    search.validate_pipelines = delete_after_validation
    with pytest.raises(ApiError):
        await search.index_document(uuid4(), 1, {"title": "test"})
    assert not await client.indices.exists(index=index)


async def test_managed_open_refuses_missing_and_replaced_index(isolated_search_index):
    from crawler_content.search.client import open_search_client
    from crawler_content.settings import ManagedContentSettings

    client, index = isolated_search_index
    settings = ManagedContentSettings(
        database_url="postgresql+asyncpg://u:p@localhost/content_db", rabbitmq_url="amqp://localhost/",
        elasticsearch_url=os.environ.get("CONTENT_TEST_ELASTICSEARCH_URL", "http://127.0.0.1:9200"),
        elasticsearch_index=index, elasticsearch_index_uuid="expected", object_storage_endpoint="http://localhost:9000",
        object_storage_access_key="key", object_storage_secret_key="secret", object_storage_bucket="bucket",
    )
    with pytest.raises(IncompatibleMappingError):
        async with open_search_client(settings):
            pytest.fail("missing index must not be accepted")
    assert not await client.indices.exists(index=index)
    await SearchClient(client, index).ensure_index()
    original_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    settings.elasticsearch_index_uuid = original_uuid
    async with open_search_client(settings):
        pass
    await client.indices.delete(index=index)
    await SearchClient(client, index).ensure_index()
    replacement_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    assert replacement_uuid != original_uuid
    with pytest.raises(IncompatibleMappingError):
        async with open_search_client(settings):
            pytest.fail("replacement must not be accepted")
    assert (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"] == replacement_uuid


@pytest.mark.parametrize("setting", ["default_pipeline", "final_pipeline"])
async def test_deployment_validation_rejects_pipeline_without_changes(isolated_search_index, setting):
    client, index = isolated_search_index
    pipeline = index + "-pipeline"
    search = SearchClient(client, index)
    await search.ensure_index()
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    await client.ingest.put_pipeline(id=pipeline, processors=[{"set": {"field": "title", "value": "changed"}}])
    try:
        await client.indices.put_settings(index=index, settings={"index": {setting: pipeline}})
        with pytest.raises(IncompatibleMappingError):
            await search.validate_deployment_index(index_uuid)
        settings = await client.indices.get_settings(index=index, flat_settings=True)
        assert settings[index]["settings"]["index." + setting] == pipeline
    finally:
        await client.indices.put_settings(index=index, settings={"index": {setting: "_none"}})
        await client.ingest.delete_pipeline(id=pipeline)


async def test_deployment_validation_rejects_wrong_mapping(isolated_search_index):
    client, index = isolated_search_index
    mapping = search_index_mapping()
    mapping["properties"]["title"] = {"type": "keyword"}
    await client.indices.create(index=index, mappings=mapping)
    index_uuid = (await client.indices.get_settings(index=index, flat_settings=True))[index]["settings"]["index.uuid"]
    with pytest.raises(IncompatibleMappingError):
        await SearchClient(client, index).validate_deployment_index(index_uuid)
    assert (await client.indices.get_mapping(index=index))[index]["mappings"]["properties"]["title"] == {
        "type": "keyword"}


@pytest.mark.parametrize("setting", ["default_pipeline", "final_pipeline"])
async def test_ingest_pipeline_blocks_startup_and_document_writes(isolated_search_index, setting):
    client, index = isolated_search_index
    pipeline = index + "-pipeline"
    await client.ingest.put_pipeline(id=pipeline, processors=[{"set": {"field": "title", "value": "changed"}}])
    try:
        search = SearchClient(client, index)
        await search.ensure_index()
        await client.indices.put_settings(index=index, settings={"index": {setting: pipeline}})
        with pytest.raises(IncompatibleMappingError):
            await search.ensure_index()
        page_id = uuid4()
        document = {"page_id": str(page_id), "crawl_id": str(uuid4()), "url": "https://example.test/",
                    "title": "original", "text": "body", "keywords": []}
        with pytest.raises(IncompatibleMappingError):
            await search.index_document(page_id, 1, document)
        assert not await client.exists(index=index, id=str(page_id))
        await client.indices.put_settings(index=index, settings={"index": {setting: "_none"}})
        await search.index_document(page_id, 1, document)
        assert (await client.get(index=index, id=str(page_id)))["_source"] == document
    finally:
        await client.ingest.delete_pipeline(id=pipeline)


async def test_template_pipeline_is_rejected_after_index_creation(isolated_search_index):
    client, index = isolated_search_index
    pipeline, template = index + "-pipeline", index + "-template"
    await client.ingest.put_pipeline(id=pipeline, processors=[{"set": {"field": "title", "value": "changed"}}])
    try:
        await client.indices.put_index_template(
            name=template, index_patterns=[index], priority=500,
            template={"settings": {"index.default_pipeline": pipeline}},
        )
        search = SearchClient(client, index)
        with pytest.raises(IncompatibleMappingError):
            await search.ensure_index()
        assert await client.indices.exists(index=index)
    finally:
        await client.indices.delete_index_template(name=template)
        if await client.indices.exists(index=index):
            await client.indices.put_settings(index=index, settings={"index": {"default_pipeline": "_none"}})
        await client.ingest.delete_pipeline(id=pipeline)


async def test_transport_timeout_is_distinct_and_not_retried():
    connections = []
    release = asyncio.Event()

    async def stall(reader, writer):
        connections.append(writer)
        try:
            await reader.read(4096)
            await release.wait()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(stall, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    client = AsyncElasticsearch(f"http://127.0.0.1:{port}", request_timeout=0.1,
                                max_retries=0, retry_on_timeout=False)
    try:
        with pytest.raises(ConnectionTimeout):
            await client.info()
        assert len(connections) == 1
    finally:
        await client.close()
        release.set()
        server.close()
        await server.wait_closed()
