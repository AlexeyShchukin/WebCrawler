"""Check the local Compose API boundary without starting infrastructure."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]


@pytest.mark.skipif(shutil.which("docker") is None, reason="Docker CLI required")
def test_compose_api_is_published_only_on_localhost():
    result = subprocess.run(
        ["docker", "compose", "--env-file", ".env.example", "--profile", "services",
         "config", "--format", "json"],
        cwd=ROOT, capture_output=True, text=True, check=True, timeout=30,
    )
    config = json.loads(result.stdout)
    api = config["services"]["api"]
    assert api["ports"] == [{"mode": "ingress", "host_ip": "127.0.0.1", "target": 8000,
                             "published": "8000", "protocol": "tcp"}]
    assert set(api["networks"]) == {"api_frontier", "api_content", "api_ingress"}
    assert config["networks"]["api_frontier"]["internal"]
    assert config["networks"]["api_content"]["internal"]
    assert not config["networks"]["api_ingress"].get("internal", False)
    assert all("api_ingress" not in service.get("networks", {})
               for name, service in config["services"].items() if name != "api")
    assert "ports" not in config["services"]["frontier"]
    assert "ports" not in config["services"]["content"]
