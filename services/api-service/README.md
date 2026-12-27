# API Service

Public FastAPI entry point for crawl creation, status, search, and page details.
The API calls Frontier and Content over their internal HTTP interfaces. It has no
direct database, object storage, broker, or Elasticsearch connection.

## Run locally

From this directory, install the service and its development dependencies:

```powershell
uv sync --all-groups
$env:ADMIN_API_KEY = '<your-local-api-key>'
$env:API_INTERNAL_SECRET = '<distinct-frontier-api-secret>'
$env:API_REDIS_HOST = '127.0.0.1'
$env:API_REDIS_PASSWORD = '<distinct-api-redis-password>'
$env:FRONTIER_INTERNAL_URL = 'http://127.0.0.1:<frontier-port>'
$env:CONTENT_INTERNAL_URL = 'http://127.0.0.1:<content-port>'
uv run uvicorn crawler_api.app:app --host 127.0.0.1 --port 8000 --no-access-log --no-proxy-headers
```

Use reachable internal addresses for Frontier and Content. The default Compose
configuration does not publish their internal ports to the host. Missing service
URLs cause their corresponding operations to return `503`.

For Docker Compose, copy the repository `.env.example` to `.env` and configure
distinct secrets. Start PostgreSQL and Elasticsearch from the repository root:

```powershell
docker compose --env-file .env --profile services up -d postgres elasticsearch
```

Prepare `content_db`: migrate it to revision `0002`, run the
privileged Content bootstrap, provision the runtime and migrator passwords, then
apply the remaining migration as the migrator. Provision and verify a concrete
Elasticsearch index and set both `ELASTICSEARCH_INDEX` and its actual UUID in
`.env`. The [Content startup guide](../content-service/README.md#configuration-and-startup)
describes the prerequisites and index rebuild procedure. Keep credentials out
of command arguments and logs. Then, from the repository root, choose a mode:

```powershell
docker compose --env-file .env --profile services up -d --build api
# Complete crawl pipeline, including Fetcher and Redis
docker compose --env-file .env --profile services up -d --build api fetcher
```

The first command starts API and its direct dependencies; without a running
Fetcher, new crawl work remains queued. The second also starts Fetcher and Redis,
allowing queued work to progress. A healthy API process alone does not establish
that the crawl pipeline is ready or that a crawl has completed.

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
| `API_INTERNAL_SECRET` | Required for Frontier calls | Separate service credential sent only to Frontier for crawl creation and status. |
| `API_REDIS_HOST` | Required | Host of the Redis instance used for shared API rate limits. |
| `API_REDIS_PORT` | `6379` | Redis port. |
| `API_REDIS_PASSWORD` | Required | Password for the separate `api` Redis ACL user. |
| `API_WORKERS` | `1` | Number of API worker processes in Compose. |
| `FRONTIER_INTERNAL_URL` | None | Base URL for crawl creation and status. |
| `CONTENT_INTERNAL_URL` | None | Base URL for search and page details. |
| `API_MAX_START_URLS` | `100` | Maximum seed URLs per request; range 1–1,000,000. |
| `API_MAX_CRAWL_BODY_BYTES` | `5242880` | Maximum crawl request body in bytes; range 1–5,242,880. |
| `API_FRONTIER_CREATE_MAX_RESPONSE_BYTES` | `65536` | Maximum decoded Frontier creation response in bytes. |
| `API_FRONTIER_STATUS_MAX_RESPONSE_BYTES` | `65536` | Maximum decoded Frontier status response in bytes. |
| `API_CONTENT_SEARCH_MAX_RESPONSE_BYTES` | `16777216` | Maximum decoded Content search response in bytes. |
| `API_CONTENT_PAGE_MAX_RESPONSE_BYTES` | `4194304` | Maximum decoded Content page response in bytes. |
| `MAX_URL_LENGTH` | `4096` | Maximum input URL length; range 1–16,384. Configure the same value in Frontier. Frontier also checks normalized URLs. |
| `API_RATE_CREATE_PER_MINUTE` | `10` | Crawl creation requests per client per 60-second window. |
| `API_RATE_SEARCH_PER_MINUTE` | `60` | Search requests per client per 60-second window. |
| `API_RATE_READ_PER_MINUTE` | `120` | Combined page and crawl-status reads per client per 60-second window. |

Each rate limit accepts values from 1 to 1,000,000. Invalid limit configuration
prevents startup. Rate limits use the client IP reported by the server, not
arbitrary forwarded headers. The container disables proxy-header processing.
A reverse proxy needs an explicit trusted-client-IP policy before deployment.
Compose passes `API_MAX_CRAWL_BODY_BYTES` from `.env` to the API container;
when it is unset or empty, Compose uses `5242880`.
Internal response limits must be positive integers. They apply after gzip or
deflate decompression. Oversized or invalid responses return `502`. Increasing
the limits increases the memory available to each concurrent request. Content
does not bound every response field, so valid unusually large responses can
exceed these limits.

Rate limits are shared through Redis across API workers and replicas. At the
shared capacity of 10,000 client buckets, new buckets receive `429` until a
window expires. `/health` is exempt. If Redis cannot be reached or returns an
invalid result, limited requests return `503` without contacting upstreams.
Configure `API_REDIS_HOST` and the separate `API_REDIS_PASSWORD` for local runs.
Redis availability is required for API operations subject to rate limits.
All API workers and replicas must use identical rate-limit settings and the
same Redis instance. Redis is a shared point of failure; an unexpected Redis
crash can lose recent counter updates despite append-only persistence.
Compose accepts `API_WORKERS` (default `1`) to run multiple API processes on
the same published port. Multiple containers require distinct published ports
or a separately managed traffic distributor. Client IPs must be preserved for
per-client limits to work as intended.

## Public endpoints

Examples use `curl` and illustrative identifiers. Configure the API key in the
environment and use a local secret-management approach appropriate to your shell.
Set `API_INTERNAL_SECRET` to the same API-role credential configured in Frontier.
Keep it separate from `ADMIN_API_KEY` and the Fetcher credential.
Frontier calls return `503` if the API credential is missing or matches a
configured administrative key.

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
whether Frontier committed the crawl. If the crawl ID is known, check its status
before considering another submission. If no ID was received, the public API
cannot identify that crawl; investigate through the operator before retrying.
A repeated submission can create a duplicate crawl.

API allows up to 0.5 seconds for Redis admission and 9.5 seconds for each
internal HTTP request. Frontier crawl and
Content read operations have an 8-second processing deadline, including up to
2 seconds to acquire a database connection. Content search has a 7-second
Elasticsearch deadline. These deadlines do not guarantee the outcome of a
transaction whose commit or response was interrupted.

To reproduce the timeout load test, run the following from the API service
directory. It uses a dedicated Compose project, disposable data, test credentials,
and the localhost port 19883; make sure that port is free. The first command
builds the current services and the bootstrap creates a test-only database and
index. The final command removes only this test project.

```powershell
$composeArgs = @('-p', 'api-audit-budget-1225', '--env-file', '../../.env.example', '-f', '../../docker-compose.yml', '-f', 'tests/integration/compose.timeout.yml', '--profile', 'services')
docker compose @composeArgs build api frontier content
docker compose @composeArgs up -d --wait --wait-timeout 180 postgres elasticsearch rabbitmq minio
docker compose @composeArgs run --rm --no-deps content-bootstrap
$env:ELASTICSEARCH_INDEX_UUID = (docker compose @composeArgs run --rm --no-deps content-provision).Trim()
docker compose @composeArgs up -d --wait --wait-timeout 180 api
$env:API_TIMEOUT_COMPOSE_E2E = '1'
uv run pytest -q -s tests/integration/test_timeout_compose.py
Remove-Item Env:API_TIMEOUT_COMPOSE_E2E
# Optional: add Fetcher and Redis, then verify the live network boundaries.
docker compose @composeArgs build fetcher
docker compose @composeArgs up -d --wait --wait-timeout 180 api fetcher
$env:API_DEPLOYMENT_E2E = '1'
uv run pytest -q -rs tests/integration/test_deployment_config.py tests/integration/test_deployment_live.py
Remove-Item Env:API_DEPLOYMENT_E2E
Remove-Item Env:ELASTICSEARCH_INDEX_UUID
docker compose @composeArgs down
```

On 2026-12-25, this test returned 503 for 20 simultaneous blocked crawl
creations in 2.524–8.539 seconds; five concurrent searches completed within
0.392 seconds. A new crawl succeeded after the database lock was released.
These are observations from one local run, not performance guarantees.

The request body is limited to 5 MiB (5,242,880 bytes) by default, measured as it is
read. Authentication is checked before the body is read. An invalid UTF-8
body returns `400`, invalid JSON or request data returns `422`, and a body
exceeding the limit returns `413`.

### Get crawl status

```bash
curl http://127.0.0.1:8000/crawls/27f7b568-a357-44d2-a7fc-b4144bdf379e
```

A successful request returns `200`, for example:

```json
{"crawl_id":"27f7b568-a357-44d2-a7fc-b4144bdf379e","state":"running","url_counts":{"queued":1,"fetching":0,"downloaded":0,"fetched":0,"failed":0,"skipped":0}}
```

`state` is `running` when at least one URL is queued, fetching, or downloaded;
otherwise it is `completed`. All six counts are non-negative integers and are
always present. API rejects an incompatible Frontier response with `502`.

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
| `400` | The request body is not valid UTF-8. |
| `401` | Missing or invalid administrative API key. |
| `404` | Crawl or page not found. |
| `413` | Crawl request body exceeds the configured limit. |
| `422` | Invalid request or configured crawl limit exceeded. |
| `429` | Rate limit or limiter capacity exceeded; `Retry-After` gives seconds until retry. |
| `502` | Internal connection failed or the internal response was invalid or unexpected. |
| `503` | Required configuration, the rate limiter, or an internal service is unavailable. |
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
requires both replicas to fetch pages and checks one fetch per URL. Arrival
intervals are diagnostic; Redis admission intervals are verified separately by
the Fetcher integration test against a real Redis instance.

For the opt-in RabbitMQ retry-delay check, start `rabbitmq-init` in the same
disposable fixture and wait until it exits successfully. With no consumers or
messages in the fetch and five-second delay queues, set `API_RETRY_E2E=1` and
run `uv run pytest tests/integration/test_retry_topology.py -q`. The test checks
the broker's project label and loopback management port before publishing a
single test event. Remove the environment variable and tear down the disposable
project afterwards.
