"""Exercise the complete successful path through the isolated services."""

import asyncio
import os
from uuid import UUID, uuid4

import aioboto3
import asyncpg
import httpx
import pytest
from botocore.config import Config

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


async def frontier_test_auth(request):
    expected = httpx.URL(os.environ["CONTENT_E2E_FRONTIER_URL"])
    if (request.url.scheme, request.url.host, request.url.port) == (expected.scheme, expected.host, expected.port) and request.url.path.startswith("/internal/crawls"):
        request.headers["X-Internal-Secret"] = "content-e2e-api-internal-only"



async def test_http_charset_survives_fetcher_frontier_and_content():
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    origin = f"http://93.184.217.3:8080/graph/{case}/cyrillic"
    frontier = os.environ["CONTENT_E2E_FRONTIER_URL"]
    content = os.environ["CONTENT_E2E_CONTENT_URL"]
    frontier_db = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                        password="content-e2e-admin-only", database="frontier_db")
    content_db = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                       password="content-e2e-admin-only", database="content_db")
    try:
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            created = await client.post(f"{frontier}/internal/crawls", json={"seed_urls": [origin]})
            assert created.status_code == 201
            crawl_id = UUID(created.json()["crawl_id"])
            async with asyncio.timeout(90):
                while True:
                    page = await content_db.fetchrow(
                        "SELECT id, url_id, title, text, content_type, content_ref, processing_state "
                        "FROM pages WHERE crawl_id=$1", crawl_id)
                    if page and page["processing_state"] == "indexed":
                        break
                    await asyncio.sleep(.2)
            assert page["title"] == "Привет" and page["text"] == "Привет мир self"
            assert page["content_type"] == "text/html; charset=windows-1251"
            fetched = await frontier_db.fetchrow(
                "SELECT payload->>'content_type' AS content_type, payload->>'content_ref' AS content_ref "
                "FROM outbox_events WHERE routing_key='page.fetched' AND payload->>'crawl_id'=$1", str(crawl_id))
            assert fetched["content_type"] == page["content_type"] and fetched["content_ref"] == page["content_ref"]
            async with aioboto3.Session().client(
                "s3", endpoint_url=os.environ["CONTENT_TEST_S3_ENDPOINT"],
                aws_access_key_id=os.environ["CONTENT_TEST_S3_ACCESS_KEY"],
                aws_secret_access_key=os.environ["CONTENT_TEST_S3_SECRET_KEY"],
                config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
            ) as storage:
                obj = await storage.get_object(Bucket="content-e2e-raw", Key=page["content_ref"])
                assert obj["ContentType"] == page["content_type"]
                async with obj["Body"] as body:
                    assert "Привет мир".encode("windows-1251") in await body.read()
            details = await client.get(f"{content}/internal/pages/{page['id']}")
            assert details.status_code == 200 and "привет" in {x["term"] for x in details.json()["keywords"]}
            async with asyncio.timeout(30):
                while True:
                    result = await client.get(f"{content}/internal/search", params={"q": "привет", "crawl_id": str(crawl_id)})
                    if result.status_code == 200 and result.json()["total"] == 1:
                        break
                    await asyncio.sleep(.2)
            async with asyncio.timeout(30):
                while not await frontier_db.fetchval("SELECT count(*) FROM links WHERE source_url_id=$1", page["url_id"]):
                    await asyncio.sleep(.2)
    finally:
        await content_db.close()
        await frontier_db.close()


async def test_invalid_unicode_emits_content_failure_to_frontier():
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    origin = f"http://93.184.217.3:8080/graph/{case}/invalid-unicode"
    frontier = os.environ["CONTENT_E2E_FRONTIER_URL"]
    frontier_db = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                        password="content-e2e-admin-only", database="frontier_db")
    content_db = await asyncpg.connect(host="127.0.0.1", port=25439, user="content_e2e_admin",
                                       password="content-e2e-admin-only", database="content_db")
    try:
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            created = await client.post(f"{frontier}/internal/crawls", json={"seed_urls": [origin]})
            assert created.status_code == 201
            crawl_id = UUID(created.json()["crawl_id"])
            async with asyncio.timeout(90):
                while True:
                    row = await frontier_db.fetchrow(
                        "SELECT status, last_error_category FROM crawl_urls WHERE crawl_id=$1", crawl_id)
                    if row and row["status"] == "failed":
                        break
                    await asyncio.sleep(.2)
            assert row["last_error_category"] == "parsing"
            page = await content_db.fetchrow(
                "SELECT processing_state, error_category FROM pages WHERE crawl_id=$1", crawl_id)
            assert dict(page) == {"processing_state": "failed", "error_category": "parsing"}
            ledger = await content_db.fetchval(
                "SELECT count(*) FROM processed_events WHERE received_event->>'crawl_id'=$1", str(crawl_id))
            events = await content_db.fetch(
                "SELECT event_id, routing_key, payload, published_at FROM outbox_events WHERE payload->>'crawl_id'=$1",
                str(crawl_id))
            assert ledger == 1 and len(events) == 1
            assert events[0]["routing_key"] == "page.failed" and events[0]["published_at"] is not None
            assert await frontier_db.fetchval("SELECT count(*) FROM processed_events WHERE event_id=$1",
                                              events[0]["event_id"]) == 1
    finally:
        await content_db.close()
        await frontier_db.close()


async def test_frontier_fetcher_content_graph_and_search():
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    case = uuid4().hex
    origin = "http://93.184.217.3:8080"
    prefix = f"{origin}/graph/{case}"
    frontier = os.environ["CONTENT_E2E_FRONTIER_URL"]
    content = os.environ["CONTENT_E2E_CONTENT_URL"]
    fixture = os.environ["CONTENT_E2E_ORIGIN_URL"]
    db = await asyncpg.connect(
        host="127.0.0.1", port=25439, user="content_e2e_admin",
        password="content-e2e-admin-only", database="frontier_db",
    )
    content_db = await asyncpg.connect(
        host="127.0.0.1", port=25439, user="content_e2e_admin",
        password="content-e2e-admin-only", database="content_db",
    )
    try:
        async with httpx.AsyncClient(timeout=10, event_hooks={"request": [frontier_test_auth]}) as client:
            assert (await client.get(f"{fixture}/graph/{case}/observations")).status_code == 200
            created = await client.post(f"{frontier}/internal/crawls", json={"seed_urls": [f"{prefix}/start"]})
            assert created.status_code == 201, created.text
            crawl_id = UUID(created.json()["crawl_id"])
            async with asyncio.timeout(90):
                while True:
                    status = (await client.get(f"{frontier}/internal/crawls/{crawl_id}")).json()
                    pages = await content_db.fetch(
                        "SELECT id, url_id, url, title, content_ref, content_type, processing_state "
                        "FROM pages WHERE crawl_id=$1",
                        crawl_id,
                    )
                    edges = await db.fetch("SELECT source_url_id, target_url_id FROM links WHERE crawl_id=$1", crawl_id)
                    if status["url_counts"].get("fetched", 0) == 2 and len(pages) == 2 and len(edges) == 3:
                        break
                    await asyncio.sleep(0.1)

            urls = await db.fetch("SELECT id, normalized_url, status, fetch_attempt FROM crawl_urls WHERE crawl_id=$1", crawl_id)
            by_url = {row["normalized_url"]: row for row in urls}
            assert set(by_url) == {f"{prefix}/start", f"{prefix}/child"}
            assert all(row["status"] == "fetched" and row["fetch_attempt"] == 1 for row in urls)
            start = by_url[f"{prefix}/start"]["id"]
            child = by_url[f"{prefix}/child"]["id"]
            assert {(row["source_url_id"], row["target_url_id"]) for row in edges} == {
                (start, start), (start, child), (child, start),
            }
            requests = (await client.get(f"{fixture}/graph/{case}/observations")).json()
            assert requests == {"start": 1, "root": 1, "child": 1}
            assert all(row["processing_state"] == "indexed" for row in pages)
            assert {row["content_type"] for row in pages} == {
                "text/html; charset=utf-8", "application/xhtml+xml; charset=utf-8"}
            fetched_events = await db.fetch(
                "SELECT event_id, payload->>'content_ref' AS content_ref, published_at "
                "FROM outbox_events WHERE routing_key='page.fetched' AND payload->>'crawl_id'=$1",
                str(crawl_id),
            )
            assert len(fetched_events) == 2
            assert all(row["published_at"] is not None for row in fetched_events)
            assert {row["content_ref"] for row in fetched_events} == {row["content_ref"] for row in pages}
            ledger_count = await content_db.fetchval(
                "SELECT count(*) FROM processed_events WHERE received_event->>'crawl_id'=$1", str(crawl_id),
            )
            assert ledger_count == 2
            associations = await content_db.fetchval(
                "SELECT count(*) FROM page_keywords pk JOIN pages p ON p.id=pk.page_id WHERE p.crawl_id=$1", crawl_id,
            )
            assert associations > 0
            output = await content_db.fetch(
                "SELECT routing_key, published_at FROM outbox_events WHERE payload->>'crawl_id'=$1", str(crawl_id),
            )
            assert sorted(row["routing_key"] for row in output) == [
                "links.extracted", "links.extracted", "page.processed", "page.processed",
            ]
            assert all(row["published_at"] is not None for row in output)
            async with aioboto3.Session().client(
                "s3", endpoint_url=os.environ["CONTENT_TEST_S3_ENDPOINT"],
                aws_access_key_id=os.environ["CONTENT_TEST_S3_ACCESS_KEY"],
                aws_secret_access_key=os.environ["CONTENT_TEST_S3_SECRET_KEY"],
                config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
            ) as storage:
                for page in pages:
                    obj = await storage.get_object(Bucket="content-e2e-raw", Key=page["content_ref"])
                    async with obj["Body"] as body:
                        assert b"quartzfixture" in await body.read()
            for page in pages:
                response = await client.get(f"{content}/internal/pages/{page['id']}")
                assert response.status_code == 200, response.text
                assert response.json()["keywords"]
            async with asyncio.timeout(30):
                while True:
                    response = await client.get(f"{content}/internal/search", params={"q": "quartzfixture", "crawl_id": str(crawl_id)})
                    assert response.status_code == 200, response.text
                    results = response.json()
                    if results["total"] == 2:
                        break
                    await asyncio.sleep(0.1)
            assert {item["page_id"] for item in results["items"]} == {str(row["id"]) for row in pages}
    finally:
        await content_db.close()
        await db.close()
