"""Content deployment keeps migrations and runtime credentials separate."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[4]
SERVICE = ROOT / "services/content-service"


def test_content_deployment_wires_migration_and_runtime_separately():
    config = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = config["services"]
    assert services["elasticsearch"]["environment"]["action.auto_create_index"] == "false"
    migration, content = services["content-migrate"], services["content"]
    assert migration["image"] == content["image"]
    assert migration["command"] == ["alembic", "upgrade", "head"]
    assert migration["restart"] == "no"
    assert migration["networks"] == ["content_postgres"]
    assert content["depends_on"]["content-migrate"]["condition"] == "service_completed_successfully"
    assert migration["environment"]["POSTGRES_USER"] == "content_migrator"
    assert migration["environment"]["POSTGRES_PASSWORD"].startswith("${CONTENT_MIGRATOR_PASSWORD:")
    assert content["environment"]["POSTGRES_USER"] == "content_runtime"
    assert content["environment"]["POSTGRES_PASSWORD"].startswith("${CONTENT_RUNTIME_PASSWORD:")
    assert "DATABASE_URL" not in content["environment"]
    assert "RABBITMQ_URL" not in content["environment"]
    assert content["environment"]["ELASTICSEARCH_INDEX"].startswith("${ELASTICSEARCH_INDEX:")
    assert content["environment"]["ELASTICSEARCH_INDEX_UUID"].startswith("${ELASTICSEARCH_INDEX_UUID:")
    assert set(content["networks"]) == {"api_content", "content_postgres", "rabbitmq", "object_storage",
                                        "content_elasticsearch"}
    assert "ports" not in content
    assert "/health" in str(content["healthcheck"]["test"])
    assert content["stop_grace_period"] == "60s"


def test_image_contains_alembic_assets():
    dockerfile = (SERVICE / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY --from=builder --chown=crawler:crawler /app/services/content-service/alembic.ini alembic.ini" in dockerfile
    assert "COPY --from=builder --chown=crawler:crawler /app/services/content-service/alembic alembic" in dockerfile


def test_component_credentials_are_escaped_for_runtime_and_migrations(monkeypatch):
    from sqlalchemy.engine import make_url

    from crawler_content.migration_settings import database_url_from_environment
    from crawler_content.settings import ContentSettings

    password = "sample:@/%?#[]"
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("POSTGRES_USER", "content_migrator")
    monkeypatch.setenv("POSTGRES_PASSWORD", password)
    monkeypatch.setenv("CONTENT_DATABASE_HOST", "postgres")
    assert make_url(database_url_from_environment()).password == password
    values = {"postgres_user": "content_runtime", "postgres_password": password,
              "rabbitmq_user": "rabbit@user", "rabbitmq_password": password,
              "elasticsearch_url": "http://example.test:9200", "object_storage_endpoint": "http://example.test:9000",
              "object_storage_access_key": "key", "object_storage_secret_key": "secret", "object_storage_bucket": "bucket"}
    settings = ContentSettings(**values)
    assert make_url(settings.database_url).password == password
    from urllib.parse import unquote, urlsplit
    parsed = urlsplit(settings.rabbitmq_url)
    assert unquote(parsed.username) == "rabbit@user" and unquote(parsed.password) == password
