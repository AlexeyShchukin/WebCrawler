"""Exercise PV5 grants using the runtime credentials provisioned for deployment."""

import os
from uuid import uuid4

import pytest
from crawler_contracts import PageFetchedEvent
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from crawler_content.application.persistence import ContentPersistence
from crawler_content.domain.types import ExtractedPage, KeywordScore

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


async def test_deployed_runtime_credentials_enforce_ac7():
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run against the isolated Content acceptance database")
    runtime = create_async_engine(
        "postgresql+asyncpg://content_runtime:content-e2e-runtime-only@127.0.0.1:25439/content_db"
    )
    admin = create_async_engine(
        "postgresql+asyncpg://content_e2e_admin:content-e2e-admin-only@127.0.0.1:25439/content_db"
    )
    event = PageFetchedEvent(crawl_id=uuid4(), url_id=uuid4(), fetch_attempt=1,
                             final_url="https://example.test/", http_status=200,
                             content_type="text/html", content_ref="ac7/object")
    keyword = "ac7" + uuid4().hex
    extracted = ExtractedPage(title="AC7", text="content", canonical_url=None, links=(),
                              title_truncated=False, text_truncated=False, links_truncated=False)
    page_id = None
    try:
        async with runtime.connect() as connection:
            assert tuple((await connection.execute(text("SELECT session_user, current_user"))).one()) == (
                "content_runtime", "content_runtime")
            assert not await connection.scalar(text("SELECT rolsuper FROM pg_roles WHERE rolname=current_user"))

        prepared = await ContentPersistence(async_sessionmaker(runtime, expire_on_commit=False)).prepare(
            event, extracted, (KeywordScore(keyword, 0.5),))
        page_id = prepared.page_id
        async with runtime.connect() as connection:
            keyword_id = await connection.scalar(text("SELECT id FROM keywords WHERE normalized_term=:term"),
                                                 {"term": keyword})
        assert keyword_id is not None
        statements = (
            "UPDATE pages SET projection_version=projection_version+1 WHERE id=:page",
            "UPDATE pages SET projection_version=123, title='forbidden' WHERE id=:page",
            "INSERT INTO pages (projection_version) VALUES (1)",
            "INSERT INTO page_keywords(page_id, keyword_id, score) VALUES (:page, :keyword, 0.8)",
            "UPDATE page_keywords SET score=0.8 WHERE page_id=:page",
            "DELETE FROM page_keywords WHERE page_id=:page",
            "SET ROLE content_owner",
            "SET ROLE content_projection_bump",
            "SET ROLE content_migrator",
        )
        for statement in statements:
            with pytest.raises(DBAPIError, match="permission denied"):
                async with runtime.begin() as connection:
                    await connection.execute(text(statement), {"page": page_id, "keyword": keyword_id})

        async with runtime.begin() as connection:
            unchanged = (await connection.execute(text(
                "SELECT p.projection_version, p.title, pk.score FROM pages p "
                "JOIN page_keywords pk ON pk.page_id=p.id WHERE p.id=:page"
            ), {"page": page_id})).one()
            assert tuple(unchanged) == (prepared.projection_version, "AC7", 0.5)
            await connection.execute(text("SELECT id FROM pages WHERE id=:page FOR UPDATE"), {"page": page_id})
            await connection.execute(text("SELECT replace_page_keywords(:page, CAST(:keywords AS uuid[]), "
                                          "CAST(:scores AS double precision[]))"),
                                     {"page": page_id, "keywords": [keyword_id], "scores": [0.8]})
            version = await connection.scalar(text("SELECT projection_version FROM pages WHERE id=:page"),
                                              {"page": page_id})
            score = await connection.scalar(text("SELECT score FROM page_keywords WHERE page_id=:page"),
                                            {"page": page_id})
            assert version == prepared.projection_version + 2
            assert score == 0.8
    finally:
        await runtime.dispose()
        async with admin.begin() as connection:
            await connection.execute(text("DELETE FROM processed_events WHERE event_id=:event"),
                                     {"event": event.event_id})
            if page_id is not None:
                await connection.execute(text("DELETE FROM pages WHERE id=:page"), {"page": page_id})
            await connection.execute(text("DELETE FROM keywords WHERE normalized_term=:term"), {"term": keyword})
        await admin.dispose()
