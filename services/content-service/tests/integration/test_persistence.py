"""Transaction A against an isolated Content PostgreSQL database."""

import asyncio
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
import pytest_asyncio
from crawler_contracts import FailureCategory, PageFetchedEvent
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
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
        owner = await session.scalar(text("""
            SELECT pg_get_userbyid(proowner) FROM pg_proc
            WHERE oid = 'page_keywords_bump()'::regprocedure
        """))
        assert owner == "content_projection_bump"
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


async def test_prepare_uses_runtime_mutation_and_returns_committed_projection(isolated_database):
    url = make_url(isolated_database)
    assert url.host == "127.0.0.1" and url.port == 55439
    admin = create_async_engine(isolated_database)
    async with admin.begin() as connection:
        await connection.execute(text("ALTER ROLE content_runtime LOGIN PASSWORD 'runtime-test-only'"))
    runtime = create_async_engine(url.set(username="content_runtime", password="runtime-test-only"))
    try:
        async with runtime.connect() as connection:
            assert (await connection.execute(text("SELECT session_user, current_user"))).one() == (
                "content_runtime", "content_runtime")
            assert not await connection.scalar(text("SELECT rolsuper FROM pg_roles WHERE rolname=current_user"))
        sessions = async_sessionmaker(runtime, expire_on_commit=False)
        persistence = ContentPersistence(sessions)
        event = page_event()
        first = await persistence.prepare(event, extracted(), (
            KeywordScore("zulu", 0.5), KeywordScore("alpha", 0.5), KeywordScore("highest", 0.9),
        ))
        assert first.projection_version == 2
        assert first.keywords == (
            KeywordScore("highest", 0.9), KeywordScore("alpha", 0.5), KeywordScore("zulu", 0.5),
        )
        assert await persistence.prepare(event, extracted(), ()) == first
        newer = event.model_copy(update={"event_id": uuid4(), "fetch_attempt": 3, "content_ref": "new/key"})
        second = await persistence.prepare(newer, replace(extracted(), text="updated"), (
            KeywordScore("second", 0.2), KeywordScore("first", 0.8),
        ))
        assert second.page_id == first.page_id
        assert second.projection_version == 5
        assert second.keywords == (KeywordScore("first", 0.8), KeywordScore("second", 0.2))
        async with runtime.connect() as connection:
            stored = (await connection.execute(text(
                "SELECT fetch_attempt, projection_version, text FROM pages WHERE id=:id"
            ), {"id": second.page_id})).one()
            assert stored == (3, second.projection_version, "updated")
        assert await persistence.load(newer) == second
    finally:
        await runtime.dispose()
        async with admin.begin() as connection:
            await connection.execute(text("ALTER ROLE content_runtime PASSWORD NULL"))
        await admin.dispose()


async def test_extraction_failure_arbitration_preserves_prepared_and_terminal(sessions):
    persistence = ContentPersistence(sessions)
    event = page_event()
    prepared = await persistence.prepare(event, extracted(), (KeywordScore("arbitration", 0.7),))
    result = await persistence.fail_extraction(event, FailureCategory.INTERNAL, "missing")
    assert result == prepared
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(event.url_id))) == 0
    failed_event = page_event()
    failed = await persistence.fail_extraction(failed_event, FailureCategory.INTERNAL, "missing")
    assert failed.state == "failed" and failed.projection_version == failed_event.fetch_attempt
    assert await persistence.prepare(failed_event, extracted(), ()) == failed
    assert await persistence.fail_extraction(failed_event, FailureCategory.INTERNAL, "missing") == failed
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
            OutboxEvent.payload["url_id"].astext == str(failed_event.url_id))) == 1


async def test_newer_extraction_failure_runtime_and_atomic_rollback(isolated_database, monkeypatch):
    from crawler_content.application import persistence as module

    url = make_url(isolated_database)
    assert url.host == "127.0.0.1" and url.port == 55439
    admin = create_async_engine(isolated_database)
    async with admin.begin() as connection:
        await connection.execute(text("ALTER ROLE content_runtime LOGIN PASSWORD 'runtime-test-only'"))
    runtime = create_async_engine(url.set(username="content_runtime", password="runtime-test-only"))
    try:
        sessions = async_sessionmaker(runtime, expire_on_commit=False)
        persistence = ContentPersistence(sessions)
        old = page_event()
        original = await persistence.prepare(old, extracted(), (KeywordScore("failureguard", 0.5),))
        newer = old.model_copy(update={"event_id": uuid4(), "fetch_attempt": 3, "content_ref": "new/key"})
        original_snapshot = module._snapshot

        async def fail_after_changes(session, page):
            await original_snapshot(session, page)
            raise RuntimeError("injected failure after writes")

        with monkeypatch.context() as context:
            context.setattr(module, "_snapshot", fail_after_changes)
            with pytest.raises(RuntimeError, match="injected failure"):
                await persistence.fail_extraction(newer, FailureCategory.INTERNAL, "missing")
        assert await persistence.load(old) == original
        async with sessions() as session:
            assert await session.scalar(select(ProcessedEvent.id).where(ProcessedEvent.event_id == newer.event_id)) is None
            assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
                OutboxEvent.payload["url_id"].astext == str(old.url_id))) == 0
        failed = await persistence.fail_extraction(newer, FailureCategory.INTERNAL, "missing")
        assert (failed.state, failed.fetch_attempt, failed.projection_version) == ("failed", 3, 4)
        assert (failed.title, failed.text, failed.keywords) == (None, None, ())
        assert await persistence.fail_extraction(old, FailureCategory.INTERNAL, "stale") is None
        assert await persistence.load(newer) == failed
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(OutboxEvent).where(
                OutboxEvent.payload["url_id"].astext == str(old.url_id))) == 1
    finally:
        await runtime.dispose()
        async with admin.begin() as connection:
            await connection.execute(text("ALTER ROLE content_runtime PASSWORD NULL"))
        await admin.dispose()


@pytest.mark.parametrize("first", ["prepare", "failure"])
async def test_extraction_failure_races_prepare_under_lock(isolated_database, monkeypatch, first):
    from crawler_content.application import persistence as module

    engine = create_async_engine(
        isolated_database, connect_args={"server_settings": {"application_name": "content_pv2_failure_race"}},
    )
    persistence = ContentPersistence(async_sessionmaker(engine, expire_on_commit=False))
    event = page_event()
    ready, release = asyncio.Event(), asyncio.Event()
    original_marker = module._record_marker

    async def hold_first(session, received):
        await original_marker(session, received)
        if asyncio.current_task().get_name() == first:
            ready.set()
            await asyncio.wait_for(release.wait(), 10)

    monkeypatch.setattr(module, "_record_marker", hold_first)

    async def perform(kind):
        if kind == "prepare":
            return await persistence.prepare(event, extracted(), (KeywordScore("racefailure", 0.6),))
        return await persistence.fail_extraction(event, FailureCategory.INTERNAL, "missing")

    winner = asyncio.create_task(perform(first), name=first)
    other = None
    try:
        await asyncio.wait_for(ready.wait(), 10)
        other_kind = "failure" if first == "prepare" else "prepare"
        other = asyncio.create_task(perform(other_kind), name=other_kind)
        async with engine.connect() as observer:
            async def wait_for_block():
                while not await observer.scalar(text("""
                    SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                        WHERE application_name = 'content_pv2_failure_race'
                          AND wait_event_type = 'Lock' AND cardinality(pg_blocking_pids(pid)) > 0)
                """)):
                    await asyncio.sleep(0.01)
            await asyncio.wait_for(wait_for_block(), 10)
        release.set()
        won, resumed = await asyncio.wait_for(asyncio.gather(winner, other), 10)
        assert resumed == won
        assert won.state == ("indexing_pending" if first == "prepare" else "failed")
        assert won.projection_version == (2 if first == "prepare" else 1)
        async with engine.connect() as connection:
            assert await connection.scalar(text(
                "SELECT count(*) FROM processed_events WHERE event_id=:event"
            ), {"event": event.event_id}) == 1
            assert await connection.scalar(text(
                "SELECT count(*) FROM outbox_events WHERE payload->>'url_id'=:url"
            ), {"url": str(event.url_id)}) == (0 if first == "prepare" else 1)
    finally:
        release.set()
        for task in (winner, other):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(*(task for task in (winner, other) if task is not None), return_exceptions=True)
        await engine.dispose()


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


async def test_ac9_replay_preserves_maintenance_correction_and_identity(sessions):
    persistence = ContentPersistence(sessions)
    event = page_event()
    original = await persistence.prepare(event, extracted(), (
        KeywordScore("ac9alpha", 0.8), KeywordScore("ac9beta", 0.2),
    ))
    await persistence.complete(original.page_id, event.fetch_attempt, projection_version=original.projection_version)
    async with persistence.maintenance([original.page_id]) as session:
        page = await session.get(Page, original.page_id)
        page.title = "Corrected title"
        keywords = dict((await session.execute(select(Keyword.normalized_term, Keyword.id).where(
            Keyword.normalized_term.in_(["ac9alpha", "ac9beta"])
        ))).all())
        await session.execute(text("""
            SELECT public.replace_page_keywords(:page, CAST(:ids AS uuid[]), CAST(:scores AS double precision[]))
        """), {"page": original.page_id, "ids": [keywords["ac9alpha"], keywords["ac9beta"]],
                "scores": [0.1, 0.9]})

    corrected = await persistence.load(event)
    assert corrected.title == "Corrected title"
    assert corrected.keywords == (KeywordScore("ac9beta", 0.9), KeywordScore("ac9alpha", 0.1))
    assert corrected.projection_version > original.projection_version
    assert (corrected.page_id, corrected.url_id, corrected.crawl_id, corrected.fetch_attempt,
            corrected.source_event_id, corrected.url, corrected.http_status, corrected.content_type,
            corrected.content_ref, corrected.fetched_at) == (
        original.page_id, original.url_id, original.crawl_id, original.fetch_attempt,
        original.source_event_id, original.url, original.http_status, original.content_type,
        original.content_ref, original.fetched_at,
    )
    assert corrected.state == "indexed"

    async def effects():
        async with sessions() as session:
            ledger = (await session.execute(select(ProcessedEvent.id, ProcessedEvent.event_id).where(
                ProcessedEvent.event_id == event.event_id))).all()
            outbox = (await session.execute(select(OutboxEvent.event_id, OutboxEvent.routing_key).where(
                OutboxEvent.payload["url_id"].astext == str(event.url_id)).order_by(OutboxEvent.routing_key))).all()
            return ledger, outbox

    before = await effects()
    assert len(before[0]) == 1
    assert [row.routing_key for row in before[1]] == ["links.extracted", "page.processed"]
    replayed = await persistence.prepare(event, extracted(), (KeywordScore("ignoredreplay", 1.0),))
    assert replayed == corrected
    assert await effects() == before
    async with sessions() as session:
        assert await session.scalar(select(Keyword.id).where(Keyword.normalized_term == "ignoredreplay")) is None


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
        if normalized.startswith(("INSERT INTO KEYWORDS ", "SELECT PUBLIC.REPLACE_PAGE_KEYWORDS(",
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
    replacements = []
    engine = sessions.kw["bind"].sync_engine

    def record(_connection, _cursor, statement, parameters, _context, executemany):
        normalized = " ".join(statement.upper().split())
        if normalized.startswith("SELECT PUBLIC.REPLACE_PAGE_KEYWORDS("):
            replacements.append(parameters)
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
    assert len(operations) == 8  # Dictionary insert and lookup for each of four chunks.
    assert len(replacements) == 1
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
