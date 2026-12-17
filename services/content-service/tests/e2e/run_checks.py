"""Run Content acceptance against explicitly isolated local test endpoints."""

import json
import os
import subprocess
import sys

import pytest


def verify_disposable_project() -> None:
    expected = {"postgres": ("5432/tcp", "25439"), "rabbitmq": ("5672/tcp", "29867"),
                "minio": ("9000/tcp", "29900"), "elasticsearch": ("9200/tcp", "29200"),
                "frontier": ("8000/tcp", "29880"), "content": ("8000/tcp", "29882"),
                "fixture": ("8080/tcp", "29889"), "gates": ("8081/tcp", "29890")}
    for service, (container_port, host_port) in expected.items():
        name = f"content-audit-e2e-{service}-1"
        result = subprocess.run(["docker", "inspect", name], capture_output=True, text=True, timeout=10, check=True)
        details = json.loads(result.stdout)
        if len(details) != 1:
            raise RuntimeError("Invalid isolated fixture inspection")
        item = details[0]
        labels = item.get("Config", {}).get("Labels", {})
        bindings = item.get("NetworkSettings", {}).get("Ports", {}).get(container_port)
        if (labels.get("com.docker.compose.project") != "content-audit-e2e"
                or labels.get("com.docker.compose.service") != service
                or bindings != [{"HostIp": "127.0.0.1", "HostPort": host_port}]):
            raise RuntimeError("Refusing non-isolated Content acceptance endpoint")


def main() -> int:
    verify_disposable_project()
    # Deliberately replace inherited service endpoints; never read the deployment .env.
    os.environ.update({
        "CONTENT_E2E": "1",
        "CONTENT_TEST_ADMIN_URL": "postgresql+asyncpg://content_e2e_admin:content-e2e-admin-only@127.0.0.1:25439/postgres",
        "CONTENT_TEST_RABBITMQ_URL": "amqp://content_e2e_broker:content-e2e-broker-only@127.0.0.1:29867/",
        "CONTENT_TEST_S3_ENDPOINT": "http://127.0.0.1:29900",
        "CONTENT_TEST_S3_ACCESS_KEY": "content-e2e-minio",
        "CONTENT_TEST_S3_SECRET_KEY": "content-e2e-minio-only",
        "CONTENT_TEST_ELASTICSEARCH_URL": "http://127.0.0.1:29200",
        "CONTENT_TEST_DISPOSABLE_BROKER": "1",
        "CONTENT_E2E_FRONTIER_URL": "http://127.0.0.1:29880",
        "CONTENT_E2E_CONTENT_URL": "http://127.0.0.1:29882",
        "CONTENT_E2E_ORIGIN_URL": "http://127.0.0.1:29889",
        "CONTENT_E2E_GATES_URL": "http://127.0.0.1:29890",
    })
    os.environ.pop("CONTENT_TEST_BROKER_CONTAINER", None)
    return pytest.main(sys.argv[1:] or ["tests/e2e", "-o", "addopts=", "-q", "-p", "no:cacheprovider"])


if __name__ == "__main__":
    raise SystemExit(main())
