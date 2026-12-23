from fastapi.testclient import TestClient
from pydantic import TypeAdapter

from crawler_api.app import app
from crawler_api.errors import ErrorResponse, ValidationErrorResponse

ERRORS = {
    ("/crawls", "post"): {"201", "401", "422", "429", "502", "503", "504"},
    ("/crawls/{crawl_id}", "get"): {"200", "404", "422", "429", "502", "503", "504"},
    ("/search", "get"): {"200", "422", "429", "502", "503", "504"},
    ("/pages/{page_id}", "get"): {"200", "404", "422", "429", "502", "503", "504"},
}


def test_error_statuses_and_headers_are_documented():
    schema = app.openapi()
    for (path, method), expected in ERRORS.items():
        responses = schema["paths"][path][method]["responses"]
        assert expected <= responses.keys()
        assert "Retry-After" in responses["429"]["headers"]
        variants = responses["422"]["content"]["application/json"]["schema"]["anyOf"]
        assert {variant["$ref"] for variant in variants} == {
            "#/components/schemas/ErrorResponse", "#/components/schemas/ValidationErrorResponse",
        }
    assert "WWW-Authenticate" in schema["paths"]["/crawls"]["post"]["responses"]["401"]["headers"]
    parameters = {param["name"]: param for param in schema["paths"]["/search"]["get"]["parameters"]}
    assert set(parameters) == {"q", "limit", "offset", "crawl_id"}
    assert parameters["q"]["schema"]["maxLength"] == 500
    assert parameters["limit"]["schema"]["maximum"] == 100
    assert {"APIKeyHeader": []} in schema["paths"]["/crawls"]["post"]["security"]
    for path in ("/search", "/crawls/{crawl_id}", "/pages/{page_id}"):
        assert not schema["paths"][path]["get"].get("security")


def test_actual_error_shapes_match_the_documented_models(monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    monkeypatch.setenv("API_MAX_START_URLS", "1")
    monkeypatch.setenv("API_RATE_SEARCH_PER_MINUTE", "1")
    monkeypatch.delenv("CONTENT_INTERNAL_URL", raising=False)
    adapter = TypeAdapter(ErrorResponse | ValidationErrorResponse)
    with TestClient(app) as client:
        missing_key = client.post("/crawls", json={"start_urls": ["https://example.com/"]})
        invalid_url = client.post("/crawls", headers={"X-API-Key": "test-key"}, json={"start_urls": []})
        too_many = client.post("/crawls", headers={"X-API-Key": "test-key"},
                               json={"start_urls": ["https://example.com/"] * 2})
        unavailable = client.get("/search", params={"q": "word"})
        limited = client.get("/search", params={"q": "word"})
    assert [r.status_code for r in (missing_key, invalid_url, too_many, unavailable, limited)] == [401, 422, 422, 503, 429]
    for response in (missing_key, invalid_url, too_many, unavailable, limited):
        adapter.validate_python(response.json())
    assert missing_key.headers["WWW-Authenticate"]
    assert limited.headers["Retry-After"]
