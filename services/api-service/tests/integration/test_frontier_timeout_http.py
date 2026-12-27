"""A public timeout must leave a bounded Frontier operation."""

import os
import socket
import subprocess
import time
from pathlib import Path
from textwrap import dedent
from urllib.error import URLError
from urllib.request import urlopen

import aiohttp
import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app


def test_frontier_operation_is_cancelled_after_public_timeout(monkeypatch, tmp_path):
    frontier_dir = Path(__file__).resolve().parents[3] / "frontier-service"
    python = frontier_dir / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if not python.is_file():
        pytest.skip("Frontier development environment is required")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    marker = tmp_path / "cancelled"
    script = dedent('''
        import asyncio, importlib, sys, uvicorn
        from pathlib import Path
        from crawler_frontier.app import create_app
        from crawler_frontier.application.crawl_service import CrawlService
        from crawler_frontier.database import get_session
        from crawler_frontier.domain.policy import FrontierPolicy

        router = importlib.import_module("crawler_frontier.api.router")
        router._INTERNAL_OPERATION_TIMEOUT_SECONDS = 0.4
        async def stalled(self, *args, **kwargs):
            try:
                await asyncio.sleep(30)
            finally:
                Path(sys.argv[2]).write_text("cancelled")
        CrawlService.create_crawl = stalled
        app = create_app()
        app.state.frontier_policy = FrontierPolicy()
        app.dependency_overrides[get_session] = lambda: object()
        uvicorn.run(app, host="127.0.0.1", port=int(sys.argv[1]),
                    lifespan="off", log_level="warning", access_log=False)
    ''')
    env = os.environ.copy()
    env.update(API_INTERNAL_SECRET="test-internal-key", FETCHER_INTERNAL_SECRET="test-fetcher-key")
    flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    process = subprocess.Popen([str(python), "-B", "-c", script, str(port), str(marker)],
                               cwd=frontier_dir, env=env, creationflags=flags)
    try:
        base = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if process.poll() is not None:
                pytest.fail("Frontier server exited during startup")
            try:
                with urlopen(base + "/openapi.json", timeout=1):
                    break
            except URLError:
                time.sleep(0.1)
        else:
            pytest.fail("Frontier server did not start")
        monkeypatch.setenv("ADMIN_API_KEY", "test-key")
        monkeypatch.setenv("API_INTERNAL_SECRET", "test-internal-key")
        monkeypatch.setenv("FRONTIER_INTERNAL_URL", base)
        with TestClient(app) as client:
            app.state.http_session._timeout = aiohttp.ClientTimeout(total=0.1)
            response = client.post("/crawls", headers={"X-API-Key": "test-key"},
                                   json={"start_urls": ["https://example.test/"]})
        assert response.status_code == 504
        deadline = time.monotonic() + 2
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert marker.read_text() == "cancelled"
    finally:
        process.terminate()
        process.wait(timeout=10)
