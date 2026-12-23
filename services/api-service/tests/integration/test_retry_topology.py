"""Opt-in test of the real RabbitMQ retry-delay topology."""

import base64
import json
import os
import subprocess
import time
from urllib.parse import quote
from urllib.request import Request, urlopen
from uuid import uuid4

import pytest
from crawler_contracts import FetchUrlEvent

BROKER = "http://127.0.0.1:29872/api"
PROJECT = "content-audit-e2e"


def management(method, path, body=None):
    token = base64.b64encode(b"content_e2e_broker:content-e2e-broker-only").decode()
    data = json.dumps(body).encode() if body is not None else None
    request = Request(BROKER + path, data=data, method=method,
                      headers={"Authorization": f"Basic {token}", "Content-Type": "application/json"})
    with urlopen(request, timeout=5) as response:
        return json.load(response)


@pytest.mark.skipif(os.environ.get("API_RETRY_E2E") != "1", reason="isolated broker required")
def test_five_second_retry_queue_returns_original_message():
    result = subprocess.run(["docker", "inspect", f"{PROJECT}-rabbitmq-1"],
                            capture_output=True, text=True, timeout=10, check=True)
    item = json.loads(result.stdout)[0]
    labels = item["Config"]["Labels"]
    assert labels.get("com.docker.compose.project") == PROJECT
    assert labels.get("com.docker.compose.service") == "rabbitmq"
    assert item["NetworkSettings"]["Ports"]["15672/tcp"] == [{"HostIp": "127.0.0.1", "HostPort": "29872"}]
    path = "/queues/%2F/"
    main_queue, delay_queue = "fetch.url.queue", "fetch.url.retry.5s.delay.queue"
    for queue in (main_queue, delay_queue):
        state = management("GET", path + quote(queue, safe=""))
        assert state["consumers"] == 0 and state["messages"] == 0
    event = FetchUrlEvent(crawl_id=uuid4(), url_id=uuid4(), fetch_attempt=1,
                          url="https://example.test/", depth=0)
    payload = event.model_dump_json()
    started = time.monotonic()
    published = management("POST", "/exchanges/%2F/crawler.retry/publish", {
        "properties": {"message_id": str(event.event_id), "delivery_mode": 2},
        "routing_key": "fetch.url.retry.5s", "payload": payload, "payload_encoding": "string",
    })
    assert published["routed"] is True
    deadline = started + 20
    while time.monotonic() < deadline:
        messages = management("POST", path + quote(main_queue, safe="") + "/get", {
            "count": 1, "ackmode": "ack_requeue_false", "encoding": "auto", "truncate": 50000,
        })
        if messages:
            break
        time.sleep(0.25)
    else:
        pytest.fail("Retry event did not reach fetch queue")
    assert time.monotonic() - started >= 4.5
    assert len(messages) == 1
    assert json.loads(messages[0]["payload"]) == json.loads(payload)
    assert messages[0]["properties"]["message_id"] == str(event.event_id)
