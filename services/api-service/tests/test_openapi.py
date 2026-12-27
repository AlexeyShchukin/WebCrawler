from fastapi.testclient import TestClient
from pydantic import TypeAdapter

from crawler_api.app import app
from crawler_api.errors import ErrorResponse, ValidationErrorResponse

ERRORS = {
    ("/crawls", "post"): {"201", "400", "401", "413", "422", "429", "502", "503", "504"},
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
    assert "whitespace" in parameters["q"]["description"].lower()
    assert "empty" in parameters["q"]["description"].lower()
    assert "offset + limit" in parameters["offset"]["description"].lower()
    assert {"APIKeyHeader": []} in schema["paths"]["/crawls"]["post"]["security"]
    for path in ("/search", "/crawls/{crawl_id}", "/pages/{page_id}"):
        assert not schema["paths"][path]["get"].get("security")
        assert "400" not in schema["paths"][path]["get"]["responses"]
        assert "413" not in schema["paths"][path]["get"]["responses"]


def test_crawl_request_schema_tracks_each_lifespan_configuration(monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    for count, length, body_limit in ((2, 128, 4096), (7, 512, 8192)):
        monkeypatch.setenv("API_MAX_START_URLS", str(count))
        monkeypatch.setenv("MAX_URL_LENGTH", str(length))
        monkeypatch.setenv("API_MAX_CRAWL_BODY_BYTES", str(body_limit))
        with TestClient(app) as client:
            schema = client.get("/openapi.json").json()
            body = schema["paths"]["/crawls"]["post"]["requestBody"]
            ref = body["content"]["application/json"]["schema"]["$ref"]
            assert ref == "#/components/schemas/CreateCrawlRequest"
            urls = schema["components"]["schemas"]["CreateCrawlRequest"]["properties"]["start_urls"]
            assert (urls["minItems"], urls["maxItems"], urls["items"]["maxLength"]) == (1, count, length)
            assert str(body_limit) in body["description"]
            assert client.post("/crawls", headers={"X-API-Key": "test-key"},
                               json={"start_urls": ["https://example.test/"] * (count + 1)}).status_code == 422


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


def test_creation_body_error_statuses_match_documentation(monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", "test-key")
    monkeypatch.setenv("API_MAX_CRAWL_BODY_BYTES", "128")
    headers = {"X-API-Key": "test-key", "Content-Type": "application/json"}
    with TestClient(app) as client:
        invalid_utf8 = client.post("/crawls", headers=headers, content=b"\xff")
        invalid_json = client.post("/crawls", headers=headers, content=b"{")
        too_large = client.post("/crawls", headers=headers, content=b" " * 129)
        invalid_query = client.get("/search", params={"q": "  "})
    assert [r.status_code for r in (invalid_utf8, invalid_json, too_large, invalid_query)] == [400, 422, 413, 422]
    for response in (invalid_utf8, invalid_json, too_large):
        ErrorResponse.model_validate(response.json())
    ValidationErrorResponse.model_validate(invalid_query.json())


def test_crawl_status_schema_documents_states_and_required_counts():
    components = app.openapi()["components"]["schemas"]
    status = components["CrawlStatusResponse"]
    counts = components["UrlCounts"]
    assert status["additionalProperties"] is False
    assert set(status["properties"]["state"]["enum"]) == {"running", "completed"}
    assert counts["additionalProperties"] is False
    assert set(counts["required"]) == {"queued", "fetching", "downloaded", "fetched", "failed", "skipped"}
    for field in counts["properties"].values():
        assert field["type"] == "integer"
        assert field["minimum"] == 0
