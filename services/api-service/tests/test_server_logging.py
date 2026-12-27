import json
import socket
import threading
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import uvicorn

from crawler_api.app import app


def test_server_command_does_not_log_sensitive_requests(monkeypatch, capsys):
    dockerfile = Path(__file__).resolve().parents[1] / "Dockerfile"
    command = next(line[4:] for line in dockerfile.read_text().splitlines() if line.startswith("CMD "))
    args = json.loads(command)
    assert args[:2] == ["uvicorn", "crawler_api.app:app"]
    assert "--no-proxy-headers" in args
    monkeypatch.setenv("ADMIN_API_KEY", "configured-secret")
    monkeypatch.setenv("API_INTERNAL_SECRET", "internal-secret-marker")
    monkeypatch.setenv("CONTENT_INTERNAL_URL", "http://127.0.0.1:1")
    monkeypatch.setenv("FRONTIER_INTERNAL_URL", "http://127.0.0.1:1")
    monkeypatch.setenv("API_RATE_SEARCH_PER_MINUTE", "1")
    config = uvicorn.Config(app, access_log="--no-access-log" not in args,
                            proxy_headers="--no-proxy-headers" not in args)
    server = uvicorn.Server(config)
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 5
        while not server.started and thread.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert server.started
        base = f"http://127.0.0.1:{sock.getsockname()[1]}"
        for path, key, expected in [
            ("/search?q=private-search-marker", None, 502),
            ("/search?q=private-search-marker", None, 429),
            ("/crawls", "bad-secret", 401),
            ("/crawls", "configured-secret", 502),
        ]:
            data = b'{"start_urls":["https://example.com/"]}' if key else None
            headers = {"X-API-Key": key, "Content-Type": "application/json"} if key else {"X-Forwarded-For": "1.2.3.4"}
            try:
                with urlopen(Request(base + path, data=data, headers=headers), timeout=3) as response:
                    status = response.status
            except HTTPError as error:
                status = error.code
            assert status == expected
        for data, content_type, expected in [
            (b"private-body-marker\xff", "text/plain", 400),
            (b'{"start_urls":["https://example.test/private-url-marker\\ud800"]}', "application/json", 422),
            (b'{"start_urls":[1e400]}', "application/json", 422),
        ]:
            request = Request(base + "/crawls", data=data,
                              headers={"X-API-Key": "configured-secret", "Content-Type": content_type})
            try:
                with urlopen(request, timeout=3) as response:
                    status = response.status
            except HTTPError as error:
                status = error.code
            assert status == expected
    finally:
        server.should_exit = True
        thread.join(timeout=5)
        sock.close()
    assert not thread.is_alive()
    output = capsys.readouterr()
    logs = output.out + output.err
    assert "Started server process" in logs
    assert "private-search-marker" not in logs
    assert "configured-secret" not in logs
    assert "bad-secret" not in logs
    assert "internal-secret-marker" not in logs
    assert "private-body-marker" not in logs
    assert "private-url-marker" not in logs
    assert "Traceback" not in logs
