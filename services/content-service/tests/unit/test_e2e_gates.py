"""Deterministic, test-only controls for the S10 acceptance fixture."""

import asyncio
import importlib.util
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location("content_e2e_gates", Path(__file__).parents[1] / "e2e" / "gates.py")
gates = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gates)


@pytest.mark.asyncio
async def test_armed_gate_waits_for_explicit_release():
    registry = gates.GateRegistry()
    registry.arm("after_a", "event-1")
    waiter = asyncio.create_task(registry.hit("after_a", "event-1"))
    try:
        await asyncio.wait_for(registry.reached("after_a", "event-1"), 1)
        assert not waiter.done()
        registry.release("after_a", "event-1")
        await asyncio.wait_for(waiter, 1)
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


@pytest.mark.asyncio
async def test_gate_scope_and_duplicate_arming_are_explicit():
    registry = gates.GateRegistry()
    registry.arm("after_es", "event-1")
    with pytest.raises(ValueError):
        registry.arm("after_es", "event-1")
    await asyncio.wait_for(registry.hit("after_es", "event-2"), 1)
    await asyncio.wait_for(registry.hit("after_b", "event-1"), 1)
    with pytest.raises(KeyError):
        registry.release("after_es", "missing")


def test_compose_uses_disposable_network_and_test_only_credentials():
    import ipaddress

    import yaml

    compose = yaml.safe_load((Path(__file__).parents[1] / "e2e" / "compose.yml").read_text(encoding="utf-8"))
    assert compose["name"] == "content-audit-e2e"
    assert compose["networks"]["origin"]["internal"] is True
    network = ipaddress.ip_network(compose["networks"]["origin"]["ipam"]["config"][0]["subnet"])
    for service in ("fetcher", "fixture"):
        address = ipaddress.ip_address(compose["services"][service]["networks"]["origin"]["ipv4_address"])
        assert address in network and address.is_global
    assert compose["services"]["postgres"]["tmpfs"] == ["/var/lib/postgresql/data"]
    assert compose["services"]["elasticsearch"]["environment"]["action.auto_create_index"] == "false"
    assert compose["services"]["content"]["environment"]["POSTGRES_USER"] == "content_runtime"
    assert compose["services"]["content-migrate"]["environment"]["POSTGRES_USER"] == "content_migrator"
    assert compose["services"]["content"]["depends_on"]["content-migrate"]["condition"] == "service_completed_successfully"
    assert "${" not in str(compose)


@pytest.mark.asyncio
async def test_http_gate_controls_only_matching_identity(monkeypatch):
    import importlib

    from aiohttp.test_utils import TestClient, TestServer

    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / "e2e"))
    server = importlib.import_module("gate_server")
    async with TestClient(TestServer(server.create_app())) as client:
        assert (await client.post("/gates/after_a/event-1/arm")).status == 201
        assert (await client.post("/gates/after_a/event-1/arm")).status == 409
        assert (await client.post("/gates/after_a/event-2/hit")).status == 204
        waiting = asyncio.create_task(client.post("/gates/after_a/event-1/hit"))
        try:
            response = await asyncio.wait_for(client.get("/gates/after_a/event-1/reached"), 1)
            assert response.status == 204 and not waiting.done()
            assert (await client.post("/gates/after_a/event-1/release")).status == 204
            assert (await asyncio.wait_for(waiting, 1)).status == 204
        finally:
            waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)


@pytest.mark.asyncio
async def test_test_only_hooks_reach_exact_processing_and_publication_boundaries(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    monkeypatch.delenv("CONTENT_E2E_GATES_URL", raising=False)
    spec = importlib.util.spec_from_file_location("content_e2e_hooks", Path(__file__).parents[1] / "e2e" / "sitecustomize.py")
    hooks = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hooks)
    seen = []

    async def gate(stage, identity):
        seen.append((stage, identity))

    async def operation(*_args, **_kwargs):
        seen.append(("operation", None))
        return "confirmed"

    monkeypatch.setattr(hooks, "_gate", gate)
    for name in ("_prepare", "_index", "_complete", "_publish"):
        monkeypatch.setattr(hooks, name, AsyncMock(side_effect=operation))
    assert await hooks._prepare_with_gate(None, SimpleNamespace(event_id="event")) == "confirmed"
    assert seen == [("operation", None), ("after_a", "event")]
    seen.clear()
    assert await hooks._index_with_gate(None, "page") == "confirmed"
    assert seen == [("before_es", "page"), ("operation", None), ("after_es", "page")]
    seen.clear()
    assert await hooks._complete_with_gate(None, "page") == "confirmed"
    assert seen == [("operation", None), ("after_b", "page")]
    seen.clear()
    assert await hooks._publish_with_gate(SimpleNamespace(name="crawler.topic"), SimpleNamespace(message_id="event")) == "confirmed"
    assert seen == [("outbox_before_publish", "event"), ("operation", None), ("outbox_after_confirm", "event")]
    seen.clear()
    assert await hooks._publish_with_gate(SimpleNamespace(name="crawler.dlx"), SimpleNamespace(message_id="event")) == "confirmed"
    assert seen == [("operation", None)]


@pytest.mark.asyncio
async def test_publication_gate_can_target_crawl_and_routing_key(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    monkeypatch.delenv("CONTENT_E2E_GATES_URL", raising=False)
    spec = importlib.util.spec_from_file_location("content_e2e_hooks_crawl", Path(__file__).parents[1] / "e2e" / "sitecustomize.py")
    hooks = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hooks)
    seen = []

    async def gate(stage, identity):
        seen.append((stage, identity))

    monkeypatch.setattr(hooks, "_gate", gate)
    monkeypatch.setattr(hooks, "_publish", AsyncMock(return_value="confirmed"))
    message = SimpleNamespace(message_id="event", body=b'{"crawl_id":"crawl"}')
    await hooks._publish_with_gate(SimpleNamespace(name="crawler.topic"), message, routing_key="links.extracted")
    assert seen == [("outbox_before_publish", "event"), ("outbox_before_crawl", "crawl-links.extracted"),
                    ("outbox_after_crawl", "crawl-links.extracted"), ("outbox_after_confirm", "event")]


def test_runner_rejects_nonisolated_project_and_port(monkeypatch):
    import json
    from types import SimpleNamespace

    spec = importlib.util.spec_from_file_location("content_e2e_runner", Path(__file__).parents[1] / "e2e" / "run_checks.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    ports = {"postgres": ("5432/tcp", "25439"), "rabbitmq": ("5672/tcp", "29867"),
             "minio": ("9000/tcp", "29900"), "elasticsearch": ("9200/tcp", "29200"),
             "frontier": ("8000/tcp", "29880"), "content": ("8000/tcp", "29882"),
             "fixture": ("8080/tcp", "29889"), "gates": ("8081/tcp", "29890")}
    wrong = None

    def inspect(command, **_kwargs):
        service = command[-1].removeprefix("content-audit-e2e-").removesuffix("-1")
        container_port, host_port = ports[service]
        label = "wrong-project" if wrong == "project" else "content-audit-e2e"
        host_ip = "0.0.0.0" if wrong == "port" else "127.0.0.1"
        item = {"Config": {"Labels": {"com.docker.compose.project": label, "com.docker.compose.service": service}},
                "NetworkSettings": {"Ports": {container_port: [{"HostIp": host_ip, "HostPort": host_port}]}}}
        return SimpleNamespace(stdout=json.dumps([item]))

    monkeypatch.setattr(runner.subprocess, "run", inspect)
    runner.verify_disposable_project()
    for wrong in ("project", "port"):
        with pytest.raises(RuntimeError, match="non-isolated"):
            runner.verify_disposable_project()
