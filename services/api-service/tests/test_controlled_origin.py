"""Verify the existing isolated crawl-graph origin used by acceptance tests."""

import asyncio
import importlib.util
import sys
from collections import Counter, defaultdict
from pathlib import Path
from types import ModuleType

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer


def test_existing_controlled_origin_covers_crawl_graph_and_failures(monkeypatch):
    services = Path(__file__).resolve().parents[2]
    fixture_stub = ModuleType("fixture_server")
    fixture_stub.create_app = lambda: None
    monkeypatch.setitem(sys.modules, "fixture_server", fixture_stub)
    source = services / "content-service" / "tests" / "e2e" / "graph_origin.py"
    spec = importlib.util.spec_from_file_location("controlled_graph_origin", source)
    module = importlib.util.module_from_spec(spec)
    original_path = sys.path.copy()
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = original_path

    async def exercise():
        app = web.Application()
        app[module.COUNTS] = defaultdict(Counter)
        app.router.add_get("/graph/{case}/{node}", module.graph)
        async with TestClient(TestServer(app)) as client:
            redirect = await client.get("/graph/check/start", allow_redirects=False)
            assert redirect.status == 302
            assert redirect.headers["Location"] == "/graph/check/root"
            root = await client.get("/graph/check/root")
            root_html = await root.text()
            assert 'href="start"' in root_html
            assert 'href="child"' in root_html and 'href="child#duplicate"' in root_html
            child = await client.get("/graph/check/child")
            assert 'href="start"' in await child.text()
            invalid = await client.get("/graph/check/invalid-unicode")
            assert b'charset="utf-7"' in await invalid.read()
            assert (await client.get("/graph/check/missing")).status == 404
            observations = await client.get("/graph/check/observations")
            assert await observations.json() == {"start": 1, "root": 1, "child": 1, "invalid-unicode": 1}

    asyncio.run(exercise())


def test_replica_origin_records_request_times_and_peers(monkeypatch):
    fixture_stub = ModuleType("fixture_server")
    fixture_stub.create_app = lambda: None
    graph_stub = ModuleType("graph_origin")
    graph_stub.COUNTS = web.AppKey("graph_counts", dict)
    graph_stub.graph = lambda request: None
    monkeypatch.setitem(sys.modules, "fixture_server", fixture_stub)
    monkeypatch.setitem(sys.modules, "graph_origin", graph_stub)
    source = Path(__file__).resolve().parent / "integration" / "replica_origin.py"
    spec = importlib.util.spec_from_file_location("replica_origin", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    async def exercise():
        app = web.Application()
        app[module.ARRIVALS] = defaultdict(list)
        app.router.add_get("/replica/{case}/{node}", module.replica_page)
        async with TestClient(TestServer(app)) as client:
            assert (await client.get("/replica/check/0")).status == 200
            assert (await client.get("/replica/check/1")).status == 200
            assert (await client.get("/replica/check/invalid")).status == 404
            response = await client.get("/replica/check/observations")
            rows = await response.json()
            assert [row["node"] for row in rows] == ["0", "1"]
            assert all(row["peer"] == "127.0.0.1" for row in rows)
            assert rows[1]["time"] > rows[0]["time"]

    asyncio.run(exercise())
