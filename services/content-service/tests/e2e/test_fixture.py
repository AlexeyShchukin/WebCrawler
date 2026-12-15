"""Smoke checks for the disposable Content acceptance fixture."""

import asyncio
import os
from uuid import uuid4

import httpx
import pytest

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


async def test_isolated_services_and_barrier_are_ready():
    if os.environ.get("CONTENT_E2E") != "1":
        pytest.skip("Run through the isolated Content acceptance runner")
    endpoints = {
        "CONTENT_E2E_FRONTIER_URL": "http://127.0.0.1:29880",
        "CONTENT_E2E_CONTENT_URL": "http://127.0.0.1:29882",
        "CONTENT_E2E_ORIGIN_URL": "http://127.0.0.1:29889",
        "CONTENT_E2E_GATES_URL": "http://127.0.0.1:29890",
    }
    assert all(os.environ.get(key) == value for key, value in endpoints.items())
    async with httpx.AsyncClient(timeout=10) as client:
        for endpoint in endpoints.values():
            assert (await client.get(endpoint + "/health")).status_code == 200
        base = endpoints["CONTENT_E2E_GATES_URL"] + "/gates/after_a/" + str(uuid4())
        assert (await client.post(base + "/arm")).status_code == 201
        pending = asyncio.create_task(client.post(base + "/hit", timeout=None))
        try:
            assert (await client.get(base + "/reached")).status_code == 204
            assert not pending.done()
            assert (await client.post(base + "/release")).status_code == 204
            assert (await asyncio.wait_for(pending, 5)).status_code == 204
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
