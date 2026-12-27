from fastapi.testclient import TestClient

from crawler_api.app import app

client = TestClient(app)


def test_health() -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {"status": "ok"}


def test_openapi_metadata() -> None:
    response = client.get("/openapi.json")
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/json"
    schema = response.json()
    assert schema["info"]["title"] == "Web Crawler API"
    assert schema["info"]["version"] == "0.1.0"


def test_openapi_documents_write_auth_and_public_search() -> None:
    schema = client.get("/openapi.json").json()
    assert {"APIKeyHeader": []} in schema["paths"]["/crawls"]["post"]["security"]
    assert schema["components"]["securitySchemes"]["APIKeyHeader"]["name"] == "X-API-Key"
    assert not schema["paths"]["/search"]["get"].get("security")
