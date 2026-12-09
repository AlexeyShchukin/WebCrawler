import inspect
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from crawler_contracts import PageFetchedEvent

from crawler_content.application.persistence import ContentPersistence
from crawler_content.application.processing import ContentProcessor, ProcessingResult
from crawler_content.storage import ObjectNotFoundError


def event():
    return PageFetchedEvent(crawl_id=uuid4(), url_id=uuid4(), fetch_attempt=1,
                            final_url='https://example.test/', http_status=200,
                            content_type='text/html', content_ref='key')


def test_completion_requires_sent_projection_version():
    parameter = inspect.signature(ContentPersistence.complete).parameters["projection_version"]
    assert parameter.default is inspect.Parameter.empty


@pytest.mark.asyncio
async def test_missing_object_records_final_failure():
    persistence = AsyncMock()
    persistence.claim_existing.return_value = (False, None)
    persistence.fail_extraction.return_value = None
    storage = AsyncMock()
    storage.read.side_effect = ObjectNotFoundError('secret')
    processor = ContentProcessor(persistence, storage, AsyncMock(), AsyncMock(), 50)
    await processor.process(event())
    assert persistence.fail_extraction.await_count == 1
    assert 'secret' not in persistence.fail_extraction.await_args.args[2]


@pytest.mark.asyncio
async def test_stale_event_is_ignored_without_loading_object():
    persistence = AsyncMock()
    persistence.claim_existing.return_value = (True, None)
    storage = AsyncMock()
    processor = ContentProcessor(persistence, storage, AsyncMock(), AsyncMock(), 50)
    assert await processor.process(event()) == ProcessingResult.IGNORED
    storage.read.assert_not_awaited()


@pytest.mark.asyncio
async def test_processing_log_has_safe_identifiers_and_duration(caplog):
    import logging

    item = event().model_copy(update={"final_url": "https://example.test/?token=private"})
    persistence = AsyncMock()
    persistence.claim_existing.return_value = (True, None)
    processor = ContentProcessor(persistence, AsyncMock(), AsyncMock(), AsyncMock(), 50)
    with caplog.at_level(logging.INFO, logger="crawler_content.application.processing"):
        assert await processor.process(item) == ProcessingResult.IGNORED
    record = next(record for record in caplog.records if record.getMessage().startswith("content_processing"))
    assert record.event_id == str(item.event_id) and record.crawl_id == str(item.crawl_id)
    assert record.url_id == str(item.url_id) and record.stage == "content"
    assert record.duration_ms >= 0 and record.failure_category == "none"
    assert "private" not in record.getMessage()


@pytest.mark.asyncio
async def test_processing_error_log_is_sanitized(caplog):
    import logging

    persistence = AsyncMock()
    persistence.claim_existing.side_effect = TimeoutError("private token and html")
    processor = ContentProcessor(persistence, AsyncMock(), AsyncMock(), AsyncMock(), 50)
    with caplog.at_level(logging.WARNING, logger="crawler_content.application.processing"), pytest.raises(TimeoutError):
        await processor.process(event())
    record = next(record for record in caplog.records if record.getMessage().startswith("content_processing"))
    assert record.failure_category == "retryable" and record.stage == "content"
    assert "private" not in record.getMessage() and record.exc_info is None


@pytest.mark.asyncio
async def test_processing_cancellation_is_logged_and_propagated(caplog, monkeypatch):
    import asyncio
    import logging

    processor = ContentProcessor(AsyncMock(), AsyncMock(), AsyncMock(), AsyncMock(), 50)
    monkeypatch.setattr(processor, "_process", AsyncMock(side_effect=asyncio.CancelledError()))
    with caplog.at_level(logging.INFO, logger="crawler_content.application.processing"), pytest.raises(asyncio.CancelledError):
        await processor.process(event())
    record = next(record for record in caplog.records if record.getMessage().startswith("content_processing"))
    assert record.outcome == "cancelled" and record.failure_category == "cancelled"


@pytest.mark.asyncio
async def test_final_extraction_failure_logs_category_without_exception_details(caplog):
    import logging

    persistence = AsyncMock()
    persistence.claim_existing.return_value = (False, None)
    persistence.fail_extraction.return_value = None
    storage = AsyncMock()
    storage.read.side_effect = ObjectNotFoundError("secret-object-key")
    processor = ContentProcessor(persistence, storage, AsyncMock(), AsyncMock(), 50)
    with caplog.at_level(logging.WARNING, logger="crawler_content.application.processing"):
        await processor.process(event())
    record = next(record for record in caplog.records if record.getMessage().startswith("content_failure"))
    assert record.failure_category == "internal" and record.stage == "extraction"
    assert "secret-object-key" not in record.getMessage()


@pytest.mark.asyncio
async def test_index_rejection_logs_category_without_document(caplog):
    import logging
    from unittest.mock import MagicMock

    from crawler_contracts import FailureCategory

    from crawler_content.domain.types import PreparedPage, ProjectionToken
    from crawler_content.failures import FailureDecision, FailureDisposition
    from crawler_content.search.projection import ProjectionDocumentRejected

    page = MagicMock(spec=PreparedPage)
    page.state = "indexing_pending"
    persistence = AsyncMock()
    persistence.claim_existing.return_value = (True, page)
    persistence.fail_indexing.return_value = "failed"
    projection = AsyncMock()
    projection.upsert.side_effect = ProjectionDocumentRejected(
        ProjectionToken(uuid4(), 1, 1), FailureDecision(FailureDisposition.FINAL, FailureCategory.INDEXING, "safe"))
    processor = ContentProcessor(persistence, AsyncMock(), projection, AsyncMock(), 50)
    with caplog.at_level(logging.WARNING, logger="crawler_content.application.processing"):
        assert await processor.process(event()) == ProcessingResult.FINAL_FAILED
    record = next(record for record in caplog.records if record.getMessage().startswith("content_failure"))
    assert record.failure_category == "indexing" and record.stage == "indexing"
