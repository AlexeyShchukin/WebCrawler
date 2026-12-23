# API Service

Public FastAPI entry point for crawl creation, status, search, and page details.
The API calls Frontier and Content over their internal HTTP interfaces. It has no
direct database, object storage, broker, or Elasticsearch connection.

## Run locally

From this directory, install the service and its development dependencies:

```powershell
uv sync --all-groups
$env:ADMIN_API_KEY = '<your-local-api-key>'
$env:FRONTIER_INTERNAL_URL = 'http://127.0.0.1:<frontier-port>'
$env:CONTENT_INTERNAL_URL = 'http://127.0.0.1:<content-port>'
uv run uvicorn crawler_api.app:app --host 127.0.0.1 --port 8000 --no-access-log --no-proxy-headers
```

Use reachable internal addresses for Frontier and Content. The default Compose
configuration does not publish their internal ports to the host. Missing service
URLs cause their corresponding operations to return `503`.

For Docker Compose, prepare the repository `.env` and complete the Content
database bootstrap and verified Elasticsearch index provisioning described in
the [Content startup guide](../content-service/README.md#configuration-and-startup).
Then, from the repository root:

```powershell
docker compose --env-file .env --profile services up -d --build api
```

The API is published on `127.0.0.1:8000`. Its separate `api_ingress` bridge
also permits outbound connections. Frontier and Content remain on their dedicated
internal networks. The API must not fetch crawl URLs or bypass Fetcher protections.
Use network-level egress enforcement if this separation must be enforced beyond
application policy.

`GET /health` checks that the API process responds; it does not check dependencies.
Interactive API documentation is available at `/docs`, and the OpenAPI JSON is
at `/openapi.json`.

## Configuration

Settings are read from the process environment. Compose supplies the internal
service URLs. Set secrets using the deployment's secret mechanism and do not
commit `.env` files.

| Variable | Default | Meaning |
| --- | --- | --- |
| `ADMIN_API_KEY` | Required for crawl creation | Administrative key sent as `X-API-Key`. Missing or blank configuration returns `503` for creation. |
| `FRONTIER_INTERNAL_URL` | None | Base URL for crawl creation and status. |
| `CONTENT_INTERNAL_URL` | None | Base URL for search and page details. |
| `API_MAX_START_URLS` | `100` | Maximum seed URLs per request; range 1–1,000,000. |
| `MAX_URL_LENGTH` | `4096` | Maximum input URL length; range 1–16,384. Configure the same value in Frontier. Frontier also checks normalized URLs. |
| `API_RATE_CREATE_PER_MINUTE` | `10` | Crawl creation requests per client per 60-second window. |
| `API_RATE_SEARCH_PER_MINUTE` | `60` | Search requests per client per 60-second window. |
| `API_RATE_READ_PER_MINUTE` | `120` | Combined page and crawl-status reads per client per 60-second window. |

Each rate limit accepts values from 1 to 1,000,000. Invalid limit configuration
prevents startup. Rate limits use the client IP reported by the server, not
arbitrary forwarded headers. The container disables proxy-header processing.
A reverse proxy needs an explicit trusted-client-IP policy before deployment.

The limiter runs in one process and supports one worker and one replica. Its
state resets on restart. At its 10,000-entry capacity, new client buckets receive
`429` until a window expires. `/health` is exempt. Distributed limiting is
required before scaling the API to multiple workers or replicas.

## Public endpoints

Examples use `curl` and illustrative identifiers. Configure the API key in the
environment and use a local secret-management approach appropriate to your shell.

### Create a crawl

```bash
curl -X POST http://127.0.0.1:8000/crawls \
  -H "X-API-Key: $ADMIN_API_KEY" -H 'Content-Type: application/json' \
  -d '{"start_urls":["https://example.com/"]}'
```

A successful request returns `201`:

```json
{"crawl_id":"27f7b568-a357-44d2-a7fc-b4144bdf379e"}
```

Each URL must be an absolute HTTP or HTTPS URL without userinfo, whitespace,
control characters, or backslashes. API validates input before forwarding the
original strings; Frontier owns normalization, scope, and final admission.
Missing or invalid keys return `401` with the application-specific
`WWW-Authenticate: ApiKey realm="crawler"` challenge. Creation is not
automatically retried after a timeout. The client cannot infer from a timeout
whether Frontier committed the crawl.

### Get crawl status

```bash
curl http://127.0.0.1:8000/crawls/27f7b568-a357-44d2-a7fc-b4144bdf379e
```

A successful request returns `200`, for example:

```json
{"crawl_id":"27f7b568-a357-44d2-a7fc-b4144bdf379e","state":"running","url_counts":{"queued":1,"fetching":0,"downloaded":0,"fetched":0,"failed":0,"skipped":0}}
```

### Search indexed pages

```bash
curl --get http://127.0.0.1:8000/search --data-urlencode 'q=example' \
  --data-urlencode 'limit=20' --data-urlencode 'offset=0' \
  --data-urlencode 'crawl_id=27f7b568-a357-44d2-a7fc-b4144bdf379e'
```

The `crawl_id` filter is optional. The trimmed `q` must contain 1–500
characters. A fully quoted query searches a phrase; an empty quoted phrase is
invalid. `limit` is 1–100, default 20. `offset` is 0–9999, default 0. Their sum
must not exceed 10,000. A successful response returns `200`:

```json
{"items":[{"page_id":"39f7b568-a357-44d2-a7fc-b4144bdf379e","crawl_id":"27f7b568-a357-44d2-a7fc-b4144bdf379e","url":"https://example.com/","title":"Example","score":1.0,"highlights":["An <em>example</em> page"]}],"total":1,"limit":20,"offset":0}
```

Highlights contain up to three HTML-escaped title or text fragments with matches
marked by `<em>` and `</em>`. They are `null` when no bounded fragment is
available; fragments longer than 500 characters are omitted. When rendering
HTML, allow only these markers and treat titles and URLs as untrusted text.
Search results can be delayed until Elasticsearch refreshes its index.

### Get page details

```bash
curl http://127.0.0.1:8000/pages/39f7b568-a357-44d2-a7fc-b4144bdf379e
```

A successful request returns `200`:

```json
{"page_id":"39f7b568-a357-44d2-a7fc-b4144bdf379e","crawl_id":"27f7b568-a357-44d2-a7fc-b4144bdf379e","url":"https://example.com/","canonical_url":null,"title":"Example","http_status":200,"content_type":"text/html","fetched_at":"2026-12-20T12:00:00Z","indexed_at":"2026-12-20T12:01:00Z","keywords":[{"term":"example","score":0.75}]}
```

The three read-only endpoints are currently public. An unknown crawl or page
returns `404`.

## Errors

| Status | Meaning |
| --- | --- |
| `401` | Missing or invalid administrative API key. |
| `404` | Crawl or page not found. |
| `422` | Invalid request or configured crawl limit exceeded. |
| `429` | Rate limit or limiter capacity exceeded; `Retry-After` gives seconds until retry. |
| `502` | Internal connection failed or the internal response was invalid or unexpected. |
| `503` | Required API configuration is missing or the internal service reports unavailability. |
| `504` | An internal HTTP request timed out. |

Errors use a JSON `detail` field. Validation errors may use a list of details;
other errors use a string. Upstream diagnostics are not returned to the caller.

## Checks

Run from this directory:

```powershell
uv run pytest -q
uv run ruff check src tests
uv lock --check
```

The API-to-Content search integration test requires an isolated Elasticsearch
and the Content development environment. Set `API_TEST_ELASTICSEARCH_URL` to
the isolated instance before running `tests/integration/test_search_content.py`.
It is skipped when the variable is absent.

## Isolated full-crawl acceptance

The opt-in test reuses the disposable [Content acceptance fixture](../content-service/tests/e2e/README.md)
and adds the API container. It uses synthetic pages, isolated infrastructure, and
test-only credentials. Do not combine it with the deployment Compose project.
Ensure the `content-audit-e2e` project and its volumes do not already exist and
the fixture's host ports, including API port 29883, are free. From this directory:

```powershell
docker compose --project-name content-audit-e2e --env-file ../../.env.example -f ../content-service/tests/e2e/compose.yml -f tests/integration/compose.api.yml build
docker compose --project-name content-audit-e2e --env-file ../../.env.example -f ../content-service/tests/e2e/compose.yml -f tests/integration/compose.api.yml up -d --wait --wait-timeout 180
$env:API_E2E = '1'
uv run pytest tests/integration/test_full_crawl.py -q
Remove-Item Env:API_E2E
docker compose --project-name content-audit-e2e --env-file ../../.env.example -f ../content-service/tests/e2e/compose.yml -f tests/integration/compose.api.yml down --volumes --remove-orphans
```

The test checks project labels and loopback port bindings before issuing
requests. It creates a crawl through the public API, waits for completion, and
checks search, highlights, page metadata, and origin request counts. The cleanup
command deletes only the named disposable project's resources and test volume.

To check two Fetcher replicas against the same origin and Redis, add
`-f tests/integration/compose.replicas.yml` to each Compose command above. Set
`API_REPLICAS_E2E=1` and run
`uv run pytest tests/integration/test_full_crawl.py::test_two_fetcher_replicas_share_origin_limit -q`.
The fixture records source addresses and monotonic request times. The test
requires both replicas to fetch pages, checks one fetch per URL, and uses a
350 ms minimum arrival interval for the configured 500 ms admission interval
to account for timing between Redis admission and the origin request.

For the opt-in RabbitMQ retry-delay check, start `rabbitmq-init` in the same
disposable fixture and wait until it exits successfully. With no consumers or
messages in the fetch and five-second delay queues, set `API_RETRY_E2E=1` and
run `uv run pytest tests/integration/test_retry_topology.py -q`. The test checks
the broker's project label and loopback management port before publishing a
single test event. Remove the environment variable and tear down the disposable
project afterwards.
