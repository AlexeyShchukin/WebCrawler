"""Bounded rebuild bulk and target safety."""
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from crawler_content.search.rebuild import RebuildError, publish_batch, validate_target


def action():
    page_id = uuid4()
    return {"id": str(page_id), "projection_version": 1,
            "document": {"page_id": str(page_id), "title": "sensitive text"}}


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [
    {}, {"other": {"settings": {"index.uuid": "abc"}}},
    {"target": {"settings": {"index.uuid": "abc"}}, "other": {"settings": {"index.uuid": "def"}}},
    {"target": {"settings": {}}}, {"target": {"settings": {"index.uuid": ""}}},
    {"target": {"settings": {"index.uuid": "bad\nvalue"}}},
    {"target": {"settings": {"index.uuid": 123}}},
])
async def test_verified_identity_rejects_missing_ambiguous_or_invalid_values(response):
    from crawler_content.search.rebuild import read_index_identity

    client = AsyncMock()
    client.indices.get_settings.return_value = response
    with pytest.raises(RebuildError):
        await read_index_identity(client, "target")


@pytest.mark.asyncio
async def test_verified_identity_returns_exact_name_and_uuid():
    from crawler_content.search.rebuild import read_index_identity

    client = AsyncMock()
    client.indices.get_settings.return_value = {"target": {"settings": {"index.uuid": "ABC_123-x"}}}
    assert await read_index_identity(client, "target") == ("target", "ABC_123-x")


@pytest.mark.asyncio
async def test_rebuild_uses_projection_version_and_shared_online_document(monkeypatch):
    from types import SimpleNamespace

    from crawler_content.search.projection import SearchProjection
    from crawler_content.search.rebuild import rebuild
    page = SimpleNamespace(page_id=uuid4(), crawl_id=uuid4(), url="https://example.test/",
                           title="title", text="body", fetch_attempt=1, projection_version=7,
                           state="indexing_pending", keywords=[SimpleNamespace(term="term")])
    row = SimpleNamespace(id=page.page_id, crawl_id=page.crawl_id, url=page.url, title=page.title,
                          text=page.text, fetch_attempt=page.fetch_attempt,
                          projection_version=page.projection_version)
    session = AsyncMock()
    session.execute.side_effect = [
        MagicMock(all=MagicMock(return_value=[row])),
        MagicMock(all=MagicMock(return_value=[(page.page_id, "term")])),
        MagicMock(all=MagicMock(return_value=[])),
    ]
    sessions = MagicMock()
    sessions.return_value.__aenter__.return_value = session
    search = MagicMock(index_document=AsyncMock())
    persistence = MagicMock(load_page=AsyncMock(return_value=page))
    await SearchProjection(persistence, search).upsert(page)
    publish = AsyncMock(return_value=1)
    monkeypatch.setattr("crawler_content.search.rebuild.prepare_target", AsyncMock())
    monkeypatch.setattr("crawler_content.search.rebuild.SearchClient.validate_mapping", AsyncMock())
    monkeypatch.setattr("crawler_content.search.rebuild.SearchClient.validate_pipelines", AsyncMock())
    monkeypatch.setattr("crawler_content.search.rebuild.publish_batch", publish)

    assert await rebuild(sessions, AsyncMock(), "target", "active") == 1
    action_sent = publish.await_args.args[2][0]
    assert action_sent["projection_version"] == 7 > page.fetch_attempt
    assert action_sent["document"] == search.index_document.await_args.args[2]


@pytest.mark.parametrize("target,active", [("live", "live"), ("_all", "live"), ("bad*", "live"), ("", "live")])
def test_unsafe_target_rejected(target, active):
    with pytest.raises(ValueError):
        validate_target(target, active)


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [
    {"acknowledged": False, "index": "target"}, {"acknowledged": True},
    {"acknowledged": True, "index": "other"}, {"acknowledged": 1, "index": "target"},
])
async def test_migration_create_fails_closed_on_ambiguous_result(response):
    from crawler_content.search.rebuild import prepare_target

    client = AsyncMock()
    client.indices.resolve_index.return_value = {"indices": [], "aliases": [], "data_streams": []}
    client.indices.create.return_value = response
    with pytest.raises(RebuildError):
        await prepare_target(client, "target", "active", create_only=True)
    client.indices.get_mapping.assert_not_awaited()


def test_migration_flag_is_passed_to_runner(monkeypatch, capsys):
    import sys

    from crawler_content.search import rebuild as module

    runner = AsyncMock(return_value=module.RebuildResult(0, "target", "ABC_123-x"))
    monkeypatch.setattr(module, "_run", runner)
    monkeypatch.setattr(sys, "argv", ["rebuild", "--target-index", "target", "--migration"])
    assert module.main() == 0
    assert runner.await_args.kwargs == {"create_only": True}
    output = capsys.readouterr().out
    assert "0 pages" in output and "target" in output and "ABC_123-x" in output
    assert "freeze" in output


@pytest.mark.asyncio
@pytest.mark.parametrize("active", [None, "", "  ", " active", "active "])
@pytest.mark.parametrize("create_only", [False, True])
async def test_rebuild_requires_explicit_active_index_before_opening_resources(monkeypatch, active, create_only):
    from crawler_content.search import rebuild as module

    monkeypatch.setenv("ELASTICSEARCH_URL", "http://localhost:9200")
    if active is None:
        monkeypatch.delenv("ELASTICSEARCH_INDEX", raising=False)
    else:
        monkeypatch.setenv("ELASTICSEARCH_INDEX", active)
    engine, client = MagicMock(), MagicMock()
    monkeypatch.setattr(module, "create_async_engine", engine)
    monkeypatch.setattr(module, "AsyncElasticsearch", client)
    with pytest.raises(RebuildError, match="active index"):
        await module._run("target", 100, None, None, None, create_only=create_only)
    engine.assert_not_called()
    client.assert_not_called()


@pytest.mark.parametrize("flag", [[], ["--migration"]])
def test_command_fails_without_active_index_before_opening_resources(monkeypatch, capsys, flag):
    import sys

    from crawler_content.search import rebuild as module

    monkeypatch.setenv("ELASTICSEARCH_URL", "http://localhost:9200")
    monkeypatch.delenv("ELASTICSEARCH_INDEX", raising=False)
    monkeypatch.setattr(sys, "argv", ["rebuild", "--target-index", "target", *flag])
    engine, client = MagicMock(), MagicMock()
    monkeypatch.setattr(module, "create_async_engine", engine)
    monkeypatch.setattr(module, "AsyncElasticsearch", client)
    assert module.main() == 1
    output = capsys.readouterr()
    assert "Rebuild failed" in output.err and "Validated index" not in output.out
    engine.assert_not_called()
    client.assert_not_called()


@pytest.mark.asyncio
async def test_bulk_retries_only_transient_items(monkeypatch):
    first, second = action(), action()
    transport = AsyncMock()
    transport.bulk.side_effect = [
        {"items": [{"index": {"_index": "target", "_id": first["id"], "_version": 1,
                               "result": "created", "status": 201}},
                   {"index": {"_id": second["id"], "status": 429}}]},
        {"items": [{"index": {"_index": "target", "_id": second["id"], "_version": 1,
                               "result": "updated", "status": 200}}]},
    ]
    async def no_wait(_):
        pass
    monkeypatch.setattr("crawler_content.search.rebuild.asyncio.sleep", no_wait)
    assert await publish_batch(transport, "target", [first, second]) == 2
    second_request = transport.bulk.await_args_list[1].kwargs["operations"]
    assert len(second_request) == 2 and second_request[0]["index"]["_id"] == second["id"]
    assert second_request[0]["index"]["version_type"] == "external"


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [
    ("_index", None), ("_index", "wrong"), ("_id", None), ("_id", "wrong"),
    ("_version", None), ("_version", 2), ("_version", True), ("_version", "1"),
    ("result", None), ("result", "noop"),
])
async def test_bulk_success_rejects_bad_receipt(field, value):
    item = action()
    receipt = {"_index": "target", "_id": item["id"], "_version": 1,
               "result": "created", "status": 201}
    if value is None:
        del receipt[field]
    else:
        receipt[field] = value
    transport = AsyncMock()
    transport.bulk.return_value = {"items": [{"index": receipt}]}
    with pytest.raises(RebuildError):
        await publish_batch(transport, "target", [item])
    assert transport.bulk.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("field,value", [("_index", None), ("_index", "other"),
                                        ("_version", True), ("_version", "1")])
async def test_conflict_requires_verified_concrete_index_and_integer_version(field, value):
    item = action()
    transport = AsyncMock()
    transport.bulk.return_value = {"items": [{"index": {"_id": item["id"], "status": 409,
                         "error": {"type": "version_conflict_engine_exception"}}}]}
    doc = {"_index": "target", "_id": item["id"], "_version": 1,
           "_source": item["document"], "found": True}
    if value is None:
        del doc[field]
    else:
        doc[field] = value
    transport.mget.return_value = {"docs": [doc]}
    with pytest.raises(RebuildError):
        await publish_batch(transport, "target", [item])


@pytest.mark.asyncio
@pytest.mark.parametrize("items", [[], [{"index": {"_id": "wrong", "status": 200}}],
                                    [{"index": {"_id": "unknown", "status": 400}}]])
async def test_bulk_rejects_bad_or_incomplete_item_responses(items):
    transport = AsyncMock()
    transport.bulk.return_value = {"items": items}
    with pytest.raises(RebuildError) as caught:
        await publish_batch(transport, "target", [action()])
    assert "sensitive text" not in str(caught.value)

@pytest.mark.asyncio
async def test_bulk_retries_exhausted_without_exposing_document(monkeypatch):
    item = action()
    transport = AsyncMock()
    transport.bulk.return_value = {"items": [{"index": {"_id": item["id"], "status": 429}}]}
    async def no_wait(_):
        pass
    monkeypatch.setattr("crawler_content.search.rebuild.asyncio.sleep", no_wait)
    with pytest.raises(RebuildError) as caught:
        await publish_batch(transport, "target", [item])
    assert transport.bulk.await_count == 3
    assert "sensitive text" not in str(caught.value)


@pytest.mark.asyncio
async def test_bulk_terminal_failure_is_not_retried():
    item = action()
    transport = AsyncMock()
    transport.bulk.return_value = {"items": [{"index": {"_id": item["id"], "status": 400}}]}
    with pytest.raises(RebuildError):
        await publish_batch(transport, "target", [item])
    assert transport.bulk.await_count == 1

@pytest.mark.asyncio
async def test_validation_rejects_count_mismatch():
    from crawler_content.search.rebuild import validate_rebuild

    session = AsyncMock()
    session.scalar.return_value = 2
    sessions = MagicMock()
    sessions.return_value.__aenter__.return_value = session
    client = AsyncMock()
    client.indices.refresh.return_value = {"_shards": {"total": 1, "successful": 1, "failed": 0}}
    client.count.return_value = {"count": 1, "_shards": {"total": 1, "successful": 1, "failed": 0}}
    with pytest.raises(RebuildError, match="count"):
        await validate_rebuild(sessions, client, "target")


@pytest.mark.asyncio
async def test_validation_empty_database_requires_no_search_sample():
    from crawler_content.search.rebuild import validate_rebuild

    session = AsyncMock()
    session.scalar.return_value = 0
    sessions = MagicMock()
    sessions.return_value.__aenter__.return_value = session
    client = AsyncMock()
    client.indices.refresh.return_value = {"_shards": {"total": 1, "successful": 1, "failed": 0}}
    client.count.return_value = {"count": 0, "_shards": {"total": 1, "successful": 1, "failed": 0}}
    assert await validate_rebuild(sessions, client, "target") == 0
    client.search.assert_not_awaited()


@pytest.mark.asyncio
async def test_validation_requires_sample_for_nonempty_index():
    from crawler_content.search.rebuild import validate_rebuild

    session = AsyncMock()
    session.scalar.return_value = 1
    sessions = MagicMock()
    sessions.return_value.__aenter__.return_value = session
    client = AsyncMock()
    client.indices.refresh.return_value = {"_shards": {"total": 1, "successful": 1, "failed": 0}}
    client.count.return_value = {"count": 1, "_shards": {"total": 1, "successful": 1, "failed": 0}}
    with pytest.raises(RebuildError, match="sample"):
        await validate_rebuild(sessions, client, "target")



@pytest.mark.asyncio
async def test_validation_rejects_failed_refresh_shards():
    from crawler_content.search.rebuild import validate_rebuild

    client = AsyncMock()
    client.indices.refresh.return_value = {"_shards": {"failed": 1}}
    with pytest.raises(RebuildError, match="shard"):
        await validate_rebuild(MagicMock(), client, "target")
    client.count.assert_not_awaited()


def test_command_failure_returns_nonzero_without_backend_details(monkeypatch, capsys):
    import sys

    from crawler_content.search import rebuild as module

    monkeypatch.setattr(sys, "argv", ["rebuild", "--target-index", "target"])
    monkeypatch.setattr(module, "_run", AsyncMock(side_effect=RebuildError("private document")))
    assert module.main() == 1
    captured = capsys.readouterr()
    assert "private document" not in captured.err
    assert captured.out == ""

@pytest.mark.asyncio
async def test_identity_validation_rejects_partial_mget_error():
    from types import SimpleNamespace

    from crawler_content.search.rebuild import _validate_identities

    page = SimpleNamespace(id=uuid4(), projection_version=1)
    session = AsyncMock()
    session.execute.return_value = MagicMock()
    session.execute.return_value.all.return_value = [page]
    sessions = MagicMock()
    sessions.return_value.__aenter__.return_value = session
    client = AsyncMock()
    client.mget.return_value = {"docs": [{"_id": str(page.id), "error": {"type": "unavailable"}}]}
    with pytest.raises(RebuildError, match="identity"):
        await _validate_identities(sessions, client, "target", 1)

@pytest.mark.asyncio
async def test_same_version_conflict_accepts_only_identical_document():
    item = action()
    transport = AsyncMock()
    transport.bulk.return_value = {"items": [{"index": {"_id": item["id"], "status": 409,
                                                              "error": {"type": "version_conflict_engine_exception"}}}]}
    transport.mget.return_value = {"docs": [{"_index": "target", "_id": item["id"], "found": True,
                                             "_version": item["projection_version"], "_source": item["document"]}]}
    assert await publish_batch(transport, "target", [item]) == 1
    transport.mget.return_value["docs"][0]["_source"] = {"title": "different"}
    with pytest.raises(RebuildError):
        await publish_batch(transport, "target", [item])


def test_unexpected_error_is_not_swallowed_and_hook_hides_details(monkeypatch, capsys):
    import sys

    from crawler_content.search import rebuild as module

    monkeypatch.setattr(sys, "argv", ["rebuild", "--target-index", "target"])
    monkeypatch.setattr(module, "_run", AsyncMock(side_effect=RuntimeError("private document")))
    with pytest.raises(RuntimeError) as caught:
        module.main()
    module._safe_excepthook(type(caught.value), caught.value, caught.value.__traceback__)
    captured = capsys.readouterr()
    assert "RuntimeError" in captured.err
    assert "private document" not in captured.err
    assert " in " in captured.err


@pytest.mark.asyncio
async def test_newer_version_conflict_does_not_count_as_success():
    item = action()
    transport = AsyncMock()
    transport.bulk.return_value = {"items": [{"index": {"_id": item["id"], "status": 409,
                            "error": {"type": "version_conflict_engine_exception"}}}]}
    transport.mget.return_value = {"docs": [{"_index": "target", "_id": item["id"], "found": True,
                                             "_version": item["projection_version"] + 1, "_source": item["document"]}]}
    with pytest.raises(RebuildError):
        await publish_batch(transport, "target", [item])

@pytest.mark.asyncio
async def test_conflict_with_incomplete_mget_response_fails_safely():
    item = action()
    transport = AsyncMock()
    transport.bulk.return_value = {"items": [{"index": {"_id": item["id"], "status": 409,
                            "error": {"type": "version_conflict_engine_exception"}}}]}
    transport.mget.return_value = {"docs": []}
    with pytest.raises(RebuildError, match="verify"):
        await publish_batch(transport, "target", [item])


def test_readme_requires_writers_stopped_during_retries_and_validation():
    from pathlib import Path

    readme = Path("README.md").read_text(encoding="utf-8")
    assert "All PostgreSQL and target index writers must remain stopped throughout the rebuild, retries and validation" in readme
    assert "the command does not enforce this" in readme
    assert "If writes resume before a retry, choose a fresh target" in readme
