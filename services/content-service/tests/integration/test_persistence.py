"""Transaction A against an isolated Content PostgreSQL database."""

from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from crawler_contracts import PageFetchedEvent
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_content.application.persistence import (
    ContentPersistence,
    ExistingGenerationError,
)
from crawler_content.domain.types import ExtractedPage, KeywordScore
from crawler_content.models import (
    Keyword,
    OutboxEvent,
    Page,
    PageKeyword,
    ProcessedEvent,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def sessions(isolated_database):
    engine = create_async_engine(isolated_database)
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


def page_event():
    return PageFetchedEvent(crawl_id=uuid4(), url_id=uuid4(), fetch_attempt=1,
                            final_url="https://example.test/final", http_status=200,
                            content_type="text/html", content_ref="opaque/key")


def extracted():
    return ExtractedPage(title="Title", text="Text body", canonical_url="https://example.test/canonical",
                         links=("https://example.test/link",), title_truncated=False,
                         text_truncated=True, links_truncated=False)


async def test_prepare_commits_page_ledger_and_keyword_relations(sessions):
    event = page_event()
    keywords = (KeywordScore("zulu", 0.25), KeywordScore("alpha", 0.75))
    prepared = await ContentPersistence(sessions).prepare(event, extracted(), keywords)
    async with sessions() as session:
        page = await session.scalar(select(Page).where(Page.url_id == event.url_id))
        ledger = await session.scalar(select(ProcessedEvent).where(ProcessedEvent.event_id == event.event_id))
        rows = (await session.execute(select(Keyword.normalized_term, PageKeyword.score)
                                     .join(PageKeyword, Keyword.id == PageKeyword.keyword_id)
                                     .where(PageKeyword.page_id == page.id))).all()
        assert page.id == prepared.page_id
        assert (page.processing_state, page.content_ref, page.text, page.extracted_links) == (
            "indexing_pending", "opaque/key", "Text body", ["https://example.test/link"])
        assert page.text_truncated is True
        assert ledger.received_event == event.model_dump(mode="json")
        assert dict(rows) == {"zulu": 0.25, "alpha": 0.75}
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["crawl_id"].astext == str(event.crawl_id))) == 0
    assert prepared.links == extracted().links
    assert prepared.keywords == (KeywordScore("alpha", 0.75), KeywordScore("zulu", 0.25))


async def test_failed_keyword_insert_rolls_back_every_write(sessions):
    event = page_event()
    with pytest.raises(IntegrityError):
        await ContentPersistence(sessions).prepare(event, extracted(), (KeywordScore("rollbackterm", 0.0),))
    async with sessions() as session:
        assert await session.scalar(select(Page.id).where(Page.url_id == event.url_id)) is None
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == event.event_id)) is None
        assert await session.scalar(select(Keyword.id).where(Keyword.normalized_term == "rollbackterm")) is None


async def test_same_event_resumes_persisted_data_without_overwriting(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    prepared = await persistence.prepare(event, extracted(), ())
    resumed = await persistence.prepare(event, replace(extracted(), text="changed"), (KeywordScore("changed", 1.0),))
    assert resumed == prepared
    assert await persistence.load(event) == prepared
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Page).where(Page.id == prepared.page_id)) == 1
        assert await session.scalar(select(Keyword.id).where(Keyword.normalized_term == "changed")) is None


async def test_reuses_existing_keyword_dictionary_entries(sessions):
    persistence = ContentPersistence(sessions)
    first, second = page_event(), page_event()
    first_page = await persistence.prepare(first, extracted(), (KeywordScore("sharedterm", 0.5),))
    second_page = await persistence.prepare(second, extracted(), (KeywordScore("sharedterm", 0.8),))
    async with sessions() as session:
        keyword_id = await session.scalar(select(Keyword.id).where(Keyword.normalized_term == "sharedterm"))
        rows = (await session.execute(select(PageKeyword.page_id, PageKeyword.score)
                                     .where(PageKeyword.keyword_id == keyword_id))).all()
        assert dict(rows) == {first_page.page_id: 0.5, second_page.page_id: 0.8}


async def test_reused_event_id_does_not_leave_a_second_page(sessions):
    first = page_event()
    second = page_event().model_copy(update={"event_id": first.event_id})
    persistence = ContentPersistence(sessions)
    await persistence.prepare(first, extracted(), ())
    with pytest.raises(ExistingGenerationError):
        await persistence.prepare(second, extracted(), ())
    async with sessions() as session:
        assert await session.scalar(select(Page.id).where(Page.url_id == second.url_id)) is None


async def test_equivalent_new_event_records_marker_without_reprocessing(sessions):
    event = page_event()
    equivalent = event.model_copy(update={"event_id": uuid4(), "created_at": event.created_at + timedelta(seconds=1)})
    persistence = ContentPersistence(sessions)
    prepared = await persistence.prepare(event, extracted(), (KeywordScore("original", 1.0),))
    resumed = await persistence.prepare(equivalent, replace(extracted(), text="changed"), (KeywordScore("changed", 1.0),))
    assert resumed == prepared
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(ProcessedEvent).where(
            ProcessedEvent.event_id.in_([event.event_id, equivalent.event_id]))) == 2
        assert await session.scalar(select(Keyword.id).where(Keyword.normalized_term == "changed")) is None


async def test_rejects_same_attempt_source_or_identity_conflicts(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    await persistence.prepare(event, extracted(), ())
    for conflicting in (event.model_copy(update={"event_id": uuid4(), "content_ref": "different"}),
                        event.model_copy(update={"event_id": uuid4(), "crawl_id": uuid4()}),
                        event.model_copy(update={"content_ref": "different"})):
        with pytest.raises(ExistingGenerationError):
            await persistence.prepare(conflicting, extracted(), ())
        with pytest.raises(ExistingGenerationError):
            await persistence.load(conflicting)


async def test_newer_generation_replaces_data_and_older_is_ignored(sessions):
    old = page_event()
    newer = old.model_copy(update={"event_id": uuid4(), "fetch_attempt": 2, "content_ref": "new/key"})
    stale = old.model_copy(update={"event_id": uuid4()})
    persistence = ContentPersistence(sessions)
    first = await persistence.prepare(old, extracted(), (KeywordScore("oldterm", 1.0),))
    assert await persistence.load(newer) is None
    latest = await persistence.prepare(newer, replace(extracted(), text="new text"), (KeywordScore("newterm", 1.0),))
    assert latest.page_id == first.page_id
    assert (latest.fetch_attempt, latest.text, latest.content_ref) == (2, "new text", "new/key")
    assert await persistence.prepare(stale, extracted(), (KeywordScore("ignored", 1.0),)) is None
    assert await persistence.load(old) is None
    assert await persistence.load(newer) == latest
    async with sessions() as session:
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == stale.event_id)) is not None
        terms = list(await session.scalars(select(Keyword.normalized_term).join(PageKeyword).where(PageKeyword.page_id == latest.page_id)))
        assert terms == ["newterm"]


async def test_return_terminal_page_without_reprocessing(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    prepared = await persistence.prepare(event, extracted(), ())
    async with sessions() as session, session.begin():
        page = await session.get(Page, prepared.page_id)
        page.processing_state = "failed"
        page.error_category, page.error_detail = "indexing", "final failure"
    resumed = await persistence.prepare(event, replace(extracted(), text="ignored"), ())
    assert resumed.state == "failed"
    assert resumed.text == prepared.text


async def test_failed_generation_can_have_only_metadata(sessions):
    event = page_event()
    persistence = ContentPersistence(sessions)
    prepared = await persistence.prepare(event, extracted(), ())
    async with sessions() as session, session.begin():
        page = await session.get(Page, prepared.page_id)
        page.processing_state = "failed"
        page.title, page.text, page.extracted_links = None, None, None
        page.error_category, page.error_detail = "internal", "object missing"
    resumed = await persistence.load(event)
    assert (resumed.state, resumed.title, resumed.text, resumed.links) == ("failed", None, None, ())


async def test_invalid_new_generation_rolls_back_previous_data_and_marker(sessions):
    old = page_event()
    newer = old.model_copy(update={"event_id": uuid4(), "fetch_attempt": 2, "content_ref": "new/key"})
    persistence = ContentPersistence(sessions)
    original = await persistence.prepare(old, extracted(), (KeywordScore("original", 1.0),))
    with pytest.raises(IntegrityError):
        await persistence.prepare(newer, replace(extracted(), text="new"), (KeywordScore("broken", 0.0),))
    assert await persistence.load(old) == original
    async with sessions() as session:
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == newer.event_id)) is None


async def test_duplicate_keyword_terms_fail_before_any_durable_writes(sessions):
    event = page_event()
    with pytest.raises(ValueError, match="duplicate keyword"):
        await ContentPersistence(sessions).prepare(event, extracted(),
                                                   (KeywordScore("repeated", 0.5), KeywordScore("repeated", 0.5)))
    async with sessions() as session:
        assert await session.scalar(select(Page.id).where(Page.url_id == event.url_id)) is None
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == event.event_id)) is None
        assert await session.scalar(select(Keyword.id).where(Keyword.normalized_term == "repeated")) is None


async def test_missing_keyword_id_raises_and_rolls_back(sessions, monkeypatch):
    from crawler_content.application import persistence

    async def missing_ids(session, terms):
        return {}

    monkeypatch.setattr(persistence, "_get_keyword_ids", missing_ids)
    event = page_event()
    with pytest.raises(RuntimeError, match="keyword IDs"):
        await ContentPersistence(sessions).prepare(event, extracted(), (KeywordScore("missingterm", 1.0),))
    async with sessions() as session:
        assert await session.scalar(select(Page.id).where(Page.url_id == event.url_id)) is None
        assert await session.scalar(select(Keyword.id).where(Keyword.normalized_term == "missingterm")) is None


async def test_keyword_writes_are_batched(sessions):
    from sqlalchemy import event as sqlalchemy_event

    statements = []
    engine = sessions.kw["bind"].sync_engine

    def record(_connection, _cursor, statement, _parameters, _context, _executemany):
        normalized = " ".join(statement.upper().split())
        if normalized.startswith(("INSERT INTO KEYWORDS ", "INSERT INTO PAGE_KEYWORDS ",
                                  "SELECT KEYWORDS.NORMALIZED_TERM, KEYWORDS.ID")):
            statements.append(normalized)

    sqlalchemy_event.listen(engine, "before_cursor_execute", record)
    try:
        keywords = tuple(KeywordScore(f"term{index}", 0.1) for index in range(10))
        await ContentPersistence(sessions).prepare(page_event(), extracted(), keywords)
    finally:
        sqlalchemy_event.remove(engine, "before_cursor_execute", record)
    assert len(statements) == 3


async def test_large_keyword_set_is_split_into_bounded_batches(sessions, monkeypatch):
    from sqlalchemy import event as sqlalchemy_event

    from crawler_content.application import persistence

    monkeypatch.setattr(persistence, "_KEYWORD_BATCH_SIZE", 2)
    operations = []
    engine = sessions.kw["bind"].sync_engine

    def record(_connection, _cursor, statement, parameters, _context, executemany):
        normalized = " ".join(statement.upper().split())
        if normalized.startswith(("INSERT INTO KEYWORDS ", "INSERT INTO PAGE_KEYWORDS ",
                                  "SELECT KEYWORDS.NORMALIZED_TERM, KEYWORDS.ID")):
            operations.append((normalized, parameters, executemany))

    sqlalchemy_event.listen(engine, "before_cursor_execute", record)
    try:
        keywords = tuple(KeywordScore(f"batchterm{index}", 0.1) for index in range(7))
        result = await ContentPersistence(sessions).prepare(page_event(), extracted(), keywords)
    finally:
        sqlalchemy_event.remove(engine, "before_cursor_execute", record)
    assert len(result.keywords) == 7
    assert len(operations) == 12  # insert dictionary, lookup, and link insert for each of four chunks
    for _, parameters, executemany in operations:
        if executemany:
            assert len(parameters) <= 2
        else:
            assert len(parameters) <= 6


async def test_failure_in_later_keyword_batch_rolls_back_all_batches(sessions, monkeypatch):
    from crawler_content.application import persistence

    monkeypatch.setattr(persistence, "_KEYWORD_BATCH_SIZE", 2)
    event = page_event()
    suffix = uuid4().hex
    keywords = tuple(KeywordScore(f"chunk{number}{suffix}", 0.0 if number == 4 else 0.25)
                     for number in range(5))
    with pytest.raises(IntegrityError):
        await ContentPersistence(sessions).prepare(event, extracted(), keywords)
    async with sessions() as session:
        assert await session.scalar(select(Page.id).where(Page.url_id == event.url_id)) is None
        assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == event.event_id)) is None
        assert await session.scalar(select(func.count()).select_from(Keyword).where(
            Keyword.normalized_term.in_([item.term for item in keywords]))) == 0


async def test_default_batch_boundary_persists_501_keywords(sessions):
    keywords = tuple(KeywordScore(f"boundary{index:04}", 1 / 501) for index in range(501))
    result = await ContentPersistence(sessions).prepare(page_event(), extracted(), keywords)
    assert len(result.keywords) == 501
    assert {item.term for item in result.keywords} == {item.term for item in keywords}
