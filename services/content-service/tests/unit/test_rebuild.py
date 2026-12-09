"""Bounded rebuild bulk and target safety."""
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from crawler_content.search.rebuild import RebuildError, publish_batch, validate_target


def action():
    page_id = uuid4()
    return {"id": str(page_id), "projection_version": 1,
            "document": {"page_id": str(page_id), "title": "sensitive text"}}








@pytest.mark.parametrize("target,active", [("live", "live"), ("_all", "live"), ("bad*", "live"), ("", "live")])
def test_unsafe_target_rejected(target, active):
    with pytest.raises(ValueError):
        validate_target(target, active)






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


