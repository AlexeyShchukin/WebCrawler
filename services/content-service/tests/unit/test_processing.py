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
