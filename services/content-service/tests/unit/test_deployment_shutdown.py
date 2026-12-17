"""Shutdown configuration is bounded and forwards signals to Content."""

from pathlib import Path


def test_content_container_runs_managed_server_with_grace_period():
    service = Path(__file__).resolve().parents[2]
    dockerfile = (service / "Dockerfile").read_text(encoding="utf-8")
    compose = (service.parents[1] / "docker-compose.yml").read_text(encoding="utf-8")
    content = compose.split("\n  content:\n", 1)[1].split("\nnetworks:", 1)[0]
    assert 'CMD ["uvicorn", "crawler_content.app:create_managed_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]' in dockerfile
    assert "stop_grace_period: 60s" in content
