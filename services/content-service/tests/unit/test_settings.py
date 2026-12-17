import pytest
from pydantic import ValidationError
from sqlalchemy.engine import make_url

from crawler_content.settings import ContentSettings


def base(**kwargs):
    return ContentSettings(database_url="postgresql+asyncpg://u:p@localhost/content_db", rabbitmq_url="amqp://localhost/", elasticsearch_url="http://localhost:9200", object_storage_endpoint="http://localhost:9000", object_storage_access_key="access", object_storage_secret_key="secret", object_storage_bucket="bucket", **kwargs)


def test_credentials_are_encoded_and_hidden(monkeypatch):
    monkeypatch.setenv("POSTGRES_USER", "u@name")
    monkeypatch.setenv("POSTGRES_PASSWORD", "p@ss/%")
    monkeypatch.setenv("RABBITMQ_USER", "r@user")
    monkeypatch.setenv("RABBITMQ_PASSWORD", "r@pass")
    s = ContentSettings(elasticsearch_url="http://localhost:9200", object_storage_endpoint="http://localhost:9000", object_storage_access_key="access", object_storage_secret_key="private-value", object_storage_bucket="bucket")
    assert make_url(s.database_url).password == "p@ss/%"
    assert "r%40pass" in s.rabbitmq_url
    assert "p@ss/%" not in repr(s) and "r@pass" not in repr(s) and "private-value" not in repr(s)


def test_explicit_url_precedence(monkeypatch):
    monkeypatch.setenv("POSTGRES_USER", "other")
    monkeypatch.setenv("POSTGRES_PASSWORD", "other")
    assert make_url(base().database_url).username == "u"


@pytest.mark.parametrize("kwargs", [{"database_pool_size": 0}, {"database_max_overflow": -1}, {"database_pool_timeout_seconds": 0}, {"outbox_poll_interval_seconds": float("nan")}, {"content_max_links": 0}])
def test_limits_rejected(kwargs):
    with pytest.raises(ValidationError):
        base(**kwargs)


def test_invalid_database_scheme():
    with pytest.raises(ValidationError):
        ContentSettings(database_url="sqlite:///test", rabbitmq_url="amqp://localhost/", elasticsearch_url="http://localhost:9200", object_storage_endpoint="http://localhost:9000", object_storage_access_key="a", object_storage_secret_key="b", object_storage_bucket="c")


def test_missing_settings():
    with pytest.raises(ValidationError):
        ContentSettings()


def test_invalid_settings_do_not_expose_input_values():
    marker = "audit-sensitive-marker"
    with pytest.raises(ValidationError) as error:
        ContentSettings(database_url=f"invalid://{marker}", rabbitmq_url=f"amqp://{marker}",
                        elasticsearch_url="http://localhost:9200", object_storage_endpoint="http://localhost:9000",
                        object_storage_access_key=marker, object_storage_secret_key=marker, object_storage_bucket="")
    assert marker not in str(error.value)

@pytest.mark.parametrize("value", [1, 1000])
def test_keyword_limit_accepts_boundaries(value):
    assert base(content_max_keywords=value).content_max_keywords == value


@pytest.mark.parametrize("value", [0, -1, 1001])
def test_keyword_limit_rejects_values_outside_bounds(value):
    with pytest.raises(ValidationError):
        base(content_max_keywords=value)


def test_keyword_limit_default_and_environment(monkeypatch):
    monkeypatch.delenv("CONTENT_MAX_KEYWORDS", raising=False)
    assert base().content_max_keywords == 50
    monkeypatch.setenv("CONTENT_MAX_KEYWORDS", "1000")
    assert base().content_max_keywords == 1000
    monkeypatch.setenv("CONTENT_MAX_KEYWORDS", "1001")
    with pytest.raises(ValidationError):
        base()


def test_managed_settings_require_explicit_index_and_uuid(monkeypatch):
    from crawler_content.settings import ManagedContentSettings

    monkeypatch.delenv("ELASTICSEARCH_INDEX", raising=False)
    monkeypatch.delenv("ELASTICSEARCH_INDEX_UUID", raising=False)
    values = {"database_url": "postgresql+asyncpg://u:p@localhost/content_db", "rabbitmq_url": "amqp://localhost/",
              "elasticsearch_url": "http://localhost:9200", "object_storage_endpoint": "http://localhost:9000",
              "object_storage_access_key": "access", "object_storage_secret_key": "secret", "object_storage_bucket": "bucket"}
    with pytest.raises(ValidationError):
        ManagedContentSettings(**values)
    with pytest.raises(ValidationError):
        ManagedContentSettings(**values, elasticsearch_index="pages")
    with pytest.raises(ValidationError):
        ManagedContentSettings(**values, elasticsearch_index_uuid="abc_123")
    managed = ManagedContentSettings(**values, elasticsearch_index="pages", elasticsearch_index_uuid="abc_123")
    assert (managed.elasticsearch_index, managed.elasticsearch_index_uuid) == ("pages", "abc_123")


@pytest.mark.parametrize("name,uuid", [("", "abc"), ("pages-*", "abc"), ("pages", ""),
                                       ("pages", "bad uuid")])
def test_managed_settings_reject_invalid_identity(name, uuid):
    from crawler_content.settings import ManagedContentSettings

    values = {"database_url": "postgresql+asyncpg://u:p@localhost/content_db", "rabbitmq_url": "amqp://localhost/",
              "elasticsearch_url": "http://localhost:9200", "object_storage_endpoint": "http://localhost:9000",
              "object_storage_access_key": "access", "object_storage_secret_key": "secret", "object_storage_bucket": "bucket"}
    with pytest.raises(ValidationError):
        ManagedContentSettings(**values, elasticsearch_index=name, elasticsearch_index_uuid=uuid)
