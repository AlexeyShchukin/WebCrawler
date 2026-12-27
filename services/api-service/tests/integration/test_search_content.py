"""Exercise the public API through a real Content HTTP server and Elasticsearch."""

import json
import os
import socket
import subprocess
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from crawler_api.app import app


@pytest.mark.skipif(not os.environ.get("API_TEST_ELASTICSEARCH_URL"), reason="isolated Elasticsearch required")
def test_real_content_highlights_through_public_api(monkeypatch):
    endpoint = os.environ["API_TEST_ELASTICSEARCH_URL"].rstrip("/")
    index = "api-highlight-test-" + uuid4().hex
    crawl_id, page_id, long_page_id = str(uuid4()), str(uuid4()), str(uuid4())
    mappings = {"mappings": {"properties": {
        "page_id": {"type": "keyword"}, "crawl_id": {"type": "keyword"},
        "title": {"type": "text"}, "text": {"type": "text"}, "keywords": {"type": "keyword"},
    }}}

    def es_request(method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        request = Request(endpoint + path, data=data, method=method, headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=10) as response:
            return json.load(response)

    content_dir = Path(__file__).resolve().parents[3] / "content-service"
    python = content_dir / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    script = (
        "import sys, uvicorn; from elasticsearch import AsyncElasticsearch; "
        "from crawler_content.app import create_app; from crawler_content.search.client import SearchClient; "
        "app=create_app(search_client=SearchClient(AsyncElasticsearch(sys.argv[1]),sys.argv[2])); "
        "uvicorn.run(app,host='127.0.0.1',port=int(sys.argv[3]),log_level='warning')"
    )
    process = None
    created = False
    try:
        es_request("PUT", "/" + index, mappings)
        created = True
        es_request("PUT", f"/{index}/_doc/{page_id}?refresh=true", {
            "page_id": page_id, "crawl_id": crawl_id, "url": "https://example.com/",
            "title": "<script>alert(1)</script>", "text": "real integrationneedle text", "keywords": [],
        })
        es_request("PUT", f"/{index}/_doc/{long_page_id}?refresh=true", {
            "page_id": long_page_id, "crawl_id": crawl_id, "url": "https://example.com/long",
            "title": "ordinary", "text": "prefix " * 150000 + " integrationneedle", "keywords": [],
        })
        process = subprocess.Popen([str(python), "-c", script, endpoint, index, str(port)], cwd=content_dir)
        base = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if process.poll() is not None:
                pytest.fail("Content server exited during startup")
            try:
                with urlopen(base + "/openapi.json", timeout=1):
                    break
            except URLError:
                time.sleep(0.1)
        else:
            pytest.fail("Content server did not start")
        monkeypatch.setenv("CONTENT_INTERNAL_URL", base)
        with TestClient(app) as client:
            response = client.get("/search", params={"q": "integrationneedle", "crawl_id": crawl_id})
        assert response.status_code == 200
        result = response.json()
        items = {item["page_id"]: item for item in result["items"]}
        assert result["total"] == 2
        assert set(items) == {page_id, long_page_id}
        assert items[page_id]["highlights"] == ["real <em>integrationneedle</em> text"]
        assert items[long_page_id]["highlights"] is None
    finally:
        if process is not None:
            process.terminate()
            process.wait(timeout=10)
        if created:
            es_request("DELETE", "/" + index)
