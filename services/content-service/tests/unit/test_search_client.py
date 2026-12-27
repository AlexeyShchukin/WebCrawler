"""Index setup must not hide errors or damage an existing index."""

from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from elastic_transport import ApiResponseMeta, HttpHeaders, NodeConfig
from elasticsearch import ApiError

from crawler_content.search.client import (
    IncompatibleMappingError,
    InvalidIndexResponseError,
    SearchClient,
    SearchDocumentRejected,
    open_search_client,
)
from crawler_content.search.mapping import search_index_mapping
from crawler_content.settings import ContentSettings


def api_error(status, error_type):
    meta = ApiResponseMeta(status, "1.1", HttpHeaders(), 0.0, NodeConfig("http", "localhost", 9200))
    return ApiError(error_type, meta, {"error": {"type": error_type}, "status": status})


@pytest.mark.asyncio
@pytest.mark.parametrize("before,after", [("wrong", "wrong"), ("expected", "wrong")])
async def test_managed_index_write_fails_closed_on_uuid_change(before, after):
    client = MagicMock()
    client.indices.get_settings = AsyncMock(side_effect=[
        {"pages": {"settings": {"index.uuid": before}}},
        {"pages": {"settings": {"index.uuid": after}}},
    ])
    page_id = uuid4()
    client.index = AsyncMock(return_value={"_index": "pages", "_id": str(page_id), "_version": 1,
                                           "result": "created"})
    with pytest.raises(IncompatibleMappingError):
        await SearchClient(client, "pages", expected_uuid="expected").index_document(page_id, 1, {})
    assert client.index.await_count == (0 if before == "wrong" else 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("error_type,status", [("document_parsing_exception", 400),
                                                ("version_conflict_engine_exception", 409)])
async def test_managed_write_rechecks_uuid_before_accepting_error(error_type, status):
    client = MagicMock()
    client.indices.get_settings = AsyncMock(side_effect=[
        {"pages": {"settings": {"index.uuid": "expected"}}},
        {"pages": {"settings": {"index.uuid": "replacement"}}},
    ])
    client.index = AsyncMock(side_effect=api_error(status, error_type))
    with pytest.raises(IncompatibleMappingError):
        await SearchClient(client, "pages", expected_uuid="expected").index_document(uuid4(), 1, {})


@pytest.mark.asyncio
async def test_managed_conflict_read_rechecks_uuid_after_get():
    client = MagicMock()
    client.indices.get_settings = AsyncMock(side_effect=[
        {"pages": {"settings": {"index.uuid": "expected"}}},
        {"pages": {"settings": {"index.uuid": "replacement"}}},
    ])
    page_id = uuid4()
    client.get = AsyncMock(return_value={"_index": "pages", "_id": str(page_id), "_version": 1, "_source": {}})
    with pytest.raises(IncompatibleMappingError):
        await SearchClient(client, "pages", expected_uuid="expected").get_document(page_id)


@pytest.mark.asyncio
async def test_index_document_uses_projection_version_and_validates_response():
    client = MagicMock()
    client.indices.get_settings = AsyncMock(return_value={"pages": {"settings": {}, "defaults": {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}}})
    page_id = uuid4()
    client.index = AsyncMock(return_value={"_index": "pages", "_id": str(page_id), "_version": 3,
                                           "result": "created"})
    document = {"text": "committed"}
    await SearchClient(client, "pages").index_document(page_id, 3, document)
    client.index.assert_awaited_once_with(index="pages", id=str(page_id), document=document,
                                          version=3, version_type="external")


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("_index", "wrong"), ("_id", "wrong"), ("_version", 4), ("_version", "3"),
    ("_version", True), ("result", "noop"), ("result", "deleted"),
    ("_index", None), ("_id", None), ("_version", None), ("result", None),
])
async def test_index_document_rejects_bad_response(field, value):
    client = MagicMock()
    client.indices.get_settings = AsyncMock(return_value={"pages": {"settings": {}}})
    page_id = uuid4()
    response = {"_index": "pages", "_id": str(page_id), "_version": 3, "result": "created"}
    if value is None:
        del response[field]
    else:
        response[field] = value
    client.index = AsyncMock(return_value=response)
    with pytest.raises(InvalidIndexResponseError):
        await SearchClient(client, "pages").index_document(page_id, 3, {"text": "safe"})


@pytest.mark.asyncio
async def test_index_document_accepts_updated_response():
    client = MagicMock()
    client.indices.get_settings = AsyncMock(return_value={"pages": {"settings": {}}})
    page_id = uuid4()
    client.index = AsyncMock(return_value={"_index": "pages", "_id": str(page_id), "_version": 3,
                                           "result": "updated"})
    await SearchClient(client, "pages").index_document(page_id, 3, {"text": "safe"})


@pytest.mark.asyncio
async def test_only_index_request_document_rejection_is_wrapped(setup):
    client, search = setup
    error = api_error(400, "document_parsing_exception")
    client.indices.get_settings.side_effect = error
    with pytest.raises(ApiError) as caught:
        await search.index_document(uuid4(), 3, {"text": "safe"})
    assert caught.value is error
    client.index.assert_not_awaited()
    client.indices.get_settings.side_effect = None
    client.index.side_effect = error
    with pytest.raises(SearchDocumentRejected):
        await search.index_document(uuid4(), 3, {"text": "safe"})


@pytest.fixture
def setup():
    client = MagicMock()
    async def index_result(**kwargs):
        return {"_index": kwargs["index"], "_id": kwargs["id"], "_version": kwargs["version"],
                "result": "created"}
    client.index = AsyncMock(side_effect=index_result)
    client.indices.create = AsyncMock(return_value={"acknowledged": True})
    client.indices.get_mapping = AsyncMock(return_value={"pages": {"mappings": search_index_mapping()}})
    client.indices.get_settings = AsyncMock(return_value={"pages": {"settings": {}, "defaults": {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}}})
    client.cluster.get_settings = AsyncMock(return_value={"defaults": {"action.auto_create_index": "false"}})
    client.indices.get_index_template = AsyncMock(return_value={"index_templates": []})
    return client, SearchClient(client, "pages")


@pytest.mark.asyncio
@pytest.mark.parametrize("settings,templates,allowed", [
    ({"defaults": {"action.auto_create_index": "false"}}, [], True),
    ({"defaults": {"action.auto_create_index": "true"}}, [], False),
    ({"defaults": {"action.auto_create_index": "false"},
      "persistent": {"action.auto_create_index": "true"}}, [], False),
    ({"persistent": {"action.auto_create_index": "true"},
      "transient": {"action.auto_create_index": "false"}}, [], True),
    ({"defaults": {"action.auto_create_index": "false"}},
     [{"index_template": {"index_patterns": ["page*"], "allow_auto_create": True}}], False),
    ({"defaults": {"action.auto_create_index": "false"}},
     [{"index_template": {"index_patterns": ["pa?es"], "allow_auto_create": True}}], False),
    ({"defaults": {"action.auto_create_index": "false"}},
     [{"index_template": {"index_patterns": ["other*"], "allow_auto_create": True}}], True),
    ({"defaults": {"action.auto_create_index": "false"}},
     [{"index_template": {"index_patterns": ["page*"], "data_stream": {}}}], False),
])
async def test_auto_creation_configuration_is_safe(setup, settings, templates, allowed):
    client, search = setup
    client.cluster.get_settings = AsyncMock(return_value=settings)
    client.indices.get_index_template = AsyncMock(return_value={"index_templates": templates})
    if allowed:
        await search.validate_auto_creation()
    else:
        with pytest.raises(IncompatibleMappingError):
            await search.validate_auto_creation()


@pytest.mark.asyncio
async def test_managed_validation_is_read_only_and_checks_identity(setup):
    client, search = setup
    client.indices.resolve_index = AsyncMock(return_value={"indices": [{"name": "pages"}],
                                                           "aliases": [], "data_streams": []})
    client.indices.get_settings.return_value = {"pages": {"settings": {"index.uuid": "abc"}, "defaults": {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}}}
    await search.validate_deployment_index("abc")
    client.indices.create.assert_not_awaited()
    client.indices.get_mapping.assert_awaited_once()
    assert client.indices.get_settings.await_count >= 2


@pytest.mark.asyncio
@pytest.mark.parametrize("resolved", [
    {"indices": [], "aliases": [], "data_streams": []},
    {"indices": [{"name": "other"}], "aliases": [], "data_streams": []},
    {"indices": [{"name": "pages"}], "aliases": [{"name": "pages"}], "data_streams": []},
    {"indices": [{"name": "pages"}], "aliases": [], "data_streams": [{"name": "pages"}]},
    {"indices": [{"name": "pages"}], "aliases": None, "data_streams": []},
    {"indices": [{"name": "pages"}], "aliases": [], "data_streams": None},
    {"indices": [{"name": "pages"}, {"name": "other"}], "aliases": [], "data_streams": []},
])
async def test_managed_validation_rejects_ambiguous_targets(setup, resolved):
    client, search = setup
    client.indices.resolve_index = AsyncMock(return_value=resolved)
    with pytest.raises(IncompatibleMappingError):
        await search.validate_deployment_index("abc")
    client.indices.create.assert_not_awaited()


@pytest.mark.asyncio
async def test_managed_validation_detects_replaced_uuid(setup):
    client, search = setup
    client.indices.resolve_index = AsyncMock(return_value={"indices": [{"name": "pages"}]})
    client.indices.get_settings.side_effect = [
        {"pages": {"settings": {"index.uuid": "abc"}}},
        {"pages": {"settings": {}, "defaults": {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}}},
        {"pages": {"settings": {"index.uuid": "abc"}}},
        {"pages": {"settings": {"index.uuid": "different"}}},
    ]
    with pytest.raises(IncompatibleMappingError):
        await search.validate_deployment_index("abc")
    client.indices.create.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("settings,defaults", [
    ({}, {}),
    ({"index.default_pipeline": "_none", "index.final_pipeline": "_none"}, {}),
    ({}, {"index.default_pipeline": "_none", "index.final_pipeline": "_none"}),
    ({"index.default_pipeline": "_none"}, {"index.final_pipeline": "_none"}),
    ({"index.default_pipeline": "_none"}, {"index.default_pipeline": "overridden"}),
])
async def test_pipeline_settings_allow_unset_and_none(setup, settings, defaults):
    client, search = setup
    client.indices.get_settings.return_value = {"pages": {"settings": settings, "defaults": {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000", **defaults}}}
    await search.ensure_index()
    await search.index_document(uuid4(), 1, {"text": "safe"})
    client.index.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("section,key", [
    ("settings", "index.default_pipeline"), ("settings", "index.final_pipeline"),
    ("defaults", "index.default_pipeline"), ("defaults", "index.final_pipeline"),
])
async def test_pipeline_settings_block_startup_and_writes(setup, section, key):
    client, search = setup
    client.indices.get_settings.return_value = {"pages": {"settings": {}, "defaults": {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}, section: {key: "transform", "index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}}}
    with pytest.raises(IncompatibleMappingError):
        await search.ensure_index()
    with pytest.raises(IncompatibleMappingError):
        await search.index_document(uuid4(), 1, {"text": "safe"})
    client.index.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [
    {}, {"pages": {}}, {"pages": {"settings": None}}, {"pages": {"settings": {}, "defaults": None}},
    {"pages": {"settings": {"index.final_pipeline": None}}},
    {"pages": {"settings": {}}, "other": {"settings": {}}},
])
async def test_invalid_pipeline_settings_block_writes(setup, response):
    client, search = setup
    client.indices.get_settings.return_value = response
    with pytest.raises(IncompatibleMappingError):
        await search.index_document(uuid4(), 1, {"text": "safe"})
    client.index.assert_not_awaited()


@pytest.mark.asyncio
async def test_create_and_repeated_create_validate_existing_mapping(setup):
    client, search = setup
    await search.ensure_index()
    client.indices.create.assert_awaited_once_with(index="pages", mappings=search_index_mapping())
    client.indices.create.side_effect = api_error(400, "resource_already_exists_exception")
    await search.ensure_index()
    assert client.indices.get_mapping.await_count == 2
    client.indices.delete.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [api_error(400, "illegal_argument_exception"), api_error(403, "security_exception"), api_error(500, "resource_already_exists_exception")])
async def test_other_create_errors_propagate(setup, error):
    client, search = setup
    client.indices.create.side_effect = error
    with pytest.raises(ApiError) as caught:
        await search.ensure_index()
    assert caught.value is error
    client.indices.get_mapping.assert_not_awaited()


@pytest.mark.asyncio
async def test_unacknowledged_creation_is_not_ready(setup):
    client, search = setup
    client.indices.create.return_value = {"acknowledged": False}
    with pytest.raises(ConnectionError):
        await search.ensure_index()
    client.indices.get_mapping.assert_not_awaited()


@pytest.mark.asyncio
async def test_mapping_read_failure_propagates(setup):
    client, search = setup
    client.indices.get_mapping.side_effect = TimeoutError("unavailable")
    with pytest.raises(TimeoutError):
        await search.validate_mapping()


@pytest.mark.asyncio
@pytest.mark.parametrize("settings,defaults,valid", [
    ({}, {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}, True),
    ({"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}, {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "9999"}, True),
    ({"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "12000"}, {}, True),
    ({"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "9999"}, {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}, False),
    ({}, {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "9999"}, False),
    ({}, {}, False),
    ({"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "invalid"}, {}, False),
    ({"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": True}, {}, False),
])
async def test_mapping_validation_checks_effective_result_window(setup, settings, defaults, valid):
    client, search = setup
    client.indices.get_settings.return_value = {"pages": {"settings": settings, "defaults": defaults}}
    if valid:
        await search.validate_mapping()
    else:
        with pytest.raises(IncompatibleMappingError):
            await search.validate_mapping()
    client.indices.get_settings.assert_awaited_once_with(index="pages", flat_settings=True, include_defaults=True)
    client.indices.put_settings.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["type", "dynamic", "source", "limit", "analyzer", "extra", "missing"])
async def test_incompatible_mapping_fails_readiness_without_deletion(setup, change):
    client, search = setup
    mapping = search_index_mapping()
    if change == "type":
        mapping["properties"]["title"]["type"] = "keyword"
    elif change == "dynamic":
        mapping["dynamic"] = True
    elif change == "source":
        mapping["_source"] = {"enabled": False}
    elif change == "limit":
        mapping["properties"]["url"]["ignore_above"] = 32766
    elif change == "analyzer":
        mapping["properties"]["text"]["analyzer"] = "whitespace"
    elif change == "extra":
        mapping["properties"]["html"] = {"type": "text"}
    else:
        del mapping["properties"]["url"]
    client.indices.get_mapping.return_value = {"pages": {"mappings": mapping}}
    with pytest.raises(IncompatibleMappingError):
        await search.validate_mapping()
    client.indices.create.assert_not_awaited()
    client.indices.delete.assert_not_called()


@pytest.mark.asyncio
async def test_missing_or_ambiguous_mapping_is_not_accepted(setup):
    client, search = setup
    for response in ({}, {"pages": {"mappings": {}}, "other": {"mappings": {}}}):
        client.indices.get_mapping.return_value = response
        with pytest.raises(IncompatibleMappingError):
            await search.ensure_index()


def search_settings(**kwargs):
    return ContentSettings(
        database_url="postgresql+asyncpg://u:p@localhost/content_db", rabbitmq_url="amqp://localhost/",
        elasticsearch_url="http://localhost:9200", object_storage_endpoint="http://localhost:9000",
        object_storage_access_key="key", object_storage_secret_key="secret", object_storage_bucket="bucket", **kwargs,
    )


@pytest.mark.asyncio
async def test_managed_open_validates_without_creating_index(monkeypatch):
    from crawler_content.settings import ManagedContentSettings

    client = MagicMock()
    client.close = AsyncMock()
    client.indices.create = AsyncMock()
    client.indices.resolve_index = AsyncMock(return_value={"indices": [{"name": "pages"}]})
    client.indices.get_mapping = AsyncMock(return_value={"pages": {"mappings": search_index_mapping()}})
    client.indices.get_settings = AsyncMock(return_value={"pages": {"settings": {"index.uuid": "abc"}, "defaults": {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}}})
    client.cluster.get_settings = AsyncMock(return_value={"defaults": {"action.auto_create_index": "false"}})
    client.indices.get_index_template = AsyncMock(return_value={"index_templates": []})
    monkeypatch.setattr("crawler_content.search.client.AsyncElasticsearch", MagicMock(return_value=client))
    settings = ManagedContentSettings(
        database_url="postgresql+asyncpg://u:p@localhost/content_db", rabbitmq_url="amqp://localhost/",
        elasticsearch_url="http://localhost:9200", object_storage_endpoint="http://localhost:9000",
        object_storage_access_key="key", object_storage_secret_key="secret", object_storage_bucket="bucket",
        elasticsearch_index="pages", elasticsearch_index_uuid="abc",
    )
    async with open_search_client(settings):
        client.indices.create.assert_not_awaited()
    client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_managed_client_configures_one_transport_and_closes_on_exit(monkeypatch):
    client = MagicMock()
    client.close = AsyncMock()
    client.indices.create = AsyncMock(return_value={"acknowledged": True})
    client.indices.get_mapping = AsyncMock(return_value={"pages": {"mappings": search_index_mapping()}})
    client.indices.get_settings = AsyncMock(return_value={"pages": {"settings": {}, "defaults": {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}}})
    constructor = MagicMock(return_value=client)
    monkeypatch.setattr("crawler_content.search.client.AsyncElasticsearch", constructor)
    settings = search_settings(elasticsearch_index="pages", elasticsearch_request_timeout_seconds=3)
    async with open_search_client(settings) as search:
        assert isinstance(search, SearchClient)
        await search.validate_mapping()
        client.close.assert_not_awaited()
    constructor.assert_called_once_with("http://localhost:9200", request_timeout=3, max_retries=0, retry_on_timeout=False)
    client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_managed_client_closes_after_failed_startup(monkeypatch):
    client = MagicMock()
    client.close = AsyncMock()
    client.indices.create = AsyncMock(side_effect=ConnectionError("unavailable"))
    monkeypatch.setattr("crawler_content.search.client.AsyncElasticsearch", MagicMock(return_value=client))
    with pytest.raises(ConnectionError):
        async with open_search_client(search_settings()):
            pytest.fail("startup must fail")
    client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_managed_client_closes_when_body_raises(monkeypatch):
    client = MagicMock()
    client.close = AsyncMock()
    client.indices.create = AsyncMock(return_value={"acknowledged": True})
    client.indices.get_mapping = AsyncMock(return_value={"pages": {"mappings": search_index_mapping()}})
    client.indices.get_settings = AsyncMock(return_value={"pages": {"settings": {}, "defaults": {"index.highlight.max_analyzed_offset": "1000000", "index.max_result_window": "10000"}}})
    monkeypatch.setattr("crawler_content.search.client.AsyncElasticsearch", MagicMock(return_value=client))
    with pytest.raises(RuntimeError, match="shutdown"):
        async with open_search_client(search_settings(elasticsearch_index="pages")):
            raise RuntimeError("shutdown")
    client.close.assert_awaited_once()


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf")])
def test_invalid_elasticsearch_timeout_is_rejected(timeout):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        search_settings(elasticsearch_request_timeout_seconds=timeout)

