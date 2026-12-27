"""Check the local Compose API boundary without starting infrastructure."""

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]


@pytest.mark.skipif(shutil.which("docker") is None, reason="Docker CLI required")
@pytest.mark.parametrize("override", [False, True])
def test_compose_upstream_response_limits(tmp_path, override):
    defaults = {
        "API_FRONTIER_CREATE_MAX_RESPONSE_BYTES": "65536",
        "API_FRONTIER_STATUS_MAX_RESPONSE_BYTES": "65536",
        "API_CONTENT_SEARCH_MAX_RESPONSE_BYTES": "16777216",
        "API_CONTENT_PAGE_MAX_RESPONSE_BYTES": "4194304",
    }
    expected = {key: str(index + 1000) for index, key in enumerate(defaults)} if override else defaults
    values = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    for key, value in defaults.items():
        assert f"{key}={value}" in values
    values = [line for line in values if not any(line.startswith(key + "=") for key in defaults)]
    if override:
        values.extend(f"{key}={value}" for key, value in expected.items())
    env_file = tmp_path / ".env"
    env_file.write_text("\n".join(values) + "\n", encoding="utf-8")
    environment = os.environ.copy()
    for key in defaults:
        environment.pop(key, None)
    result = subprocess.run(
        ["docker", "compose", "--env-file", str(env_file), "--profile", "services",
         "config", "--format", "json"],
        cwd=ROOT, env=environment, capture_output=True, text=True, check=True, timeout=30,
    )
    configured = json.loads(result.stdout)["services"]["api"]["environment"]
    assert {key: configured[key] for key in defaults} == expected


@pytest.mark.skipif(shutil.which("docker") is None, reason="Docker CLI required")
@pytest.mark.parametrize("override,expected", [(None, "5242880"), ("", "5242880"), ("123456", "123456")])
def test_compose_crawl_body_limit_from_env_file(tmp_path, override, expected):
    values = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    assert "API_MAX_CRAWL_BODY_BYTES=5242880" in values
    values = [line for line in values if not line.startswith("API_MAX_CRAWL_BODY_BYTES=")]
    if override is not None:
        values.append(f"API_MAX_CRAWL_BODY_BYTES={override}")
    env_file = tmp_path / ".env"
    env_file.write_text("\n".join(values) + "\n", encoding="utf-8")
    environment = os.environ.copy()
    environment.pop("API_MAX_CRAWL_BODY_BYTES", None)
    result = subprocess.run(
        ["docker", "compose", "--env-file", str(env_file), "--profile", "services",
         "config", "--format", "json"],
        cwd=ROOT, env=environment, capture_output=True, text=True, check=True, timeout=30,
    )
    config = json.loads(result.stdout)
    assert config["services"]["api"]["environment"]["API_MAX_CRAWL_BODY_BYTES"] == expected


@pytest.mark.skipif(shutil.which("docker") is None, reason="Docker CLI required")
def test_compose_api_is_published_only_on_localhost():
    result = subprocess.run(
        ["docker", "compose", "--env-file", ".env.example", "--profile", "services",
         "config", "--format", "json"],
        cwd=ROOT, capture_output=True, text=True, check=True, timeout=30,
    )
    config = json.loads(result.stdout)
    api = config["services"]["api"]
    api_environment = api["environment"]
    frontier_environment = config["services"]["frontier"]["environment"]
    fetcher_environment = config["services"]["fetcher"]["environment"]
    assert api_environment["API_INTERNAL_SECRET"] == frontier_environment["API_INTERNAL_SECRET"]
    assert fetcher_environment["FETCHER_INTERNAL_SECRET"] == frontier_environment["FETCHER_INTERNAL_SECRET"]
    assert "FETCHER_INTERNAL_SECRET" not in api_environment
    assert "API_INTERNAL_SECRET" not in fetcher_environment
    assert "REDIS_PASSWORD" not in api_environment
    assert "API_REDIS_PASSWORD" not in fetcher_environment
    assert api_environment["API_REDIS_PASSWORD"] != fetcher_environment["REDIS_PASSWORD"]
    assert "ADMIN_API_KEY" not in frontier_environment
    assert "ADMIN_API_KEY" not in fetcher_environment
    assert api_environment["API_INTERNAL_SECRET"] != fetcher_environment["FETCHER_INTERNAL_SECRET"]
    assert api["ports"] == [{"mode": "ingress", "host_ip": "127.0.0.1", "target": 8000,
                             "published": "8000", "protocol": "tcp"}]
    assert set(api["networks"]) == {"api_frontier", "api_content", "api_ingress", "api_redis"}
    assert config["networks"]["api_frontier"]["internal"]
    assert config["networks"]["api_content"]["internal"]
    assert config["networks"]["api_redis"]["internal"]
    assert not config["networks"]["api_ingress"].get("internal", False)
    assert all("api_ingress" not in service.get("networks", {})
               for name, service in config["services"].items() if name != "api")
    assert "ports" not in config["services"]["frontier"]
    assert "ports" not in config["services"]["content"]
    for service in ("api", "frontier", "content", "fetcher", "postgres", "rabbitmq", "redis", "minio", "elasticsearch"):
        assert config["services"][service].get("healthcheck", {}).get("test")
    expected_networks = {
        "api_frontier": {"api", "frontier", "fetcher"},
        "api_content": {"api", "content"},
        "frontier_postgres": {"postgres", "frontier", "frontier-migrate"},
        "content_postgres": {"postgres", "content", "content-migrate"},
        "content_elasticsearch": {"elasticsearch", "content"},
        "fetcher_redis": {"redis", "fetcher"},
        "api_redis": {"redis", "api"},
        "object_storage": {"minio", "minio-init", "content", "fetcher"},
        "rabbitmq": {"rabbitmq", "rabbitmq-init", "frontier", "content", "fetcher"},
    }
    for network, members in expected_networks.items():
        assert {name for name, service in config["services"].items() if network in service.get("networks", {})} == members
