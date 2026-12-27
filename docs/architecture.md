# Web Crawler Architecture

## Purpose

The system crawls public HTML pages from one or more seed URLs, builds a directed link graph, extracts page text and keywords, and provides full-text search.

The architecture uses four independently deployable services. Every service has its own Python project, dependency lock file, virtual environment, Docker image, and runtime configuration. RabbitMQ transports asynchronous crawl work. PostgreSQL stores authoritative crawler and content data. Redis coordinates outbound HTTP policy across Fetcher replicas and API rate limits across API workers and replicas. Object storage retains raw fetched content. Elasticsearch serves the content search index.

## Goals

- Crawl URLs reachable from configured seed URLs.
- Store admitted URLs as graph nodes and discovered hyperlinks between admitted nodes as graph edges.
- Avoid duplicate fetch tasks for each normalized URL while allowing bounded retries after a started fetch execution fails.
- Extract page title, visible text, links, and weighted keywords.
- Search indexed content by words and phrases.
- Scale HTTP fetching independently from API traffic and content processing.
- Operate safely against untrusted URLs and unreliable external websites.

## Scope

The first release supports public HTTP and HTTPS HTML pages. It does not execute JavaScript, submit forms, crawl authenticated pages, or parse PDF documents. These are separate capabilities with different resource and security requirements.

## Architecture Overview

```mermaid
flowchart LR
    Client[Client] --> API[API Service]
    API -->|Internal HTTP: create crawl / read status| Frontier[Frontier Service]
    API -->|Internal HTTP: search / page details| Content[Content Service]

    Frontier --> FrontierDB[(PostgreSQL\nfrontier_db)]
    Frontier -->|fetch.url| Broker[RabbitMQ]
    Broker -->|fetch.url| Fetcher[Fetcher Service]
    Fetcher -->|HTTP GET| Web[Public websites]
    Fetcher --> Objects[(S3-compatible Object Storage\nMinIO locally)]
    Fetcher -->|claim / renew / submit| Frontier
    Frontier -->|page.fetched, fetch.retry_requested, or page.failed| Broker
    Broker -->|page.fetched| Content[Content Service]
    Content -->|read content_ref| Objects
    Content --> ContentDB[(PostgreSQL\ncontent_db)]
    Content --> ES[(Elasticsearch)]
    Fetcher --> Redis[(Redis\ncoordination state)]
    API --> Redis
    Content -->|links.extracted| Broker
    Content -->|page.processed| Broker
    Content -->|page.failed| Broker
    Broker -->|links.extracted / page.processed / page.failed (content stage)| Frontier
```

### Data flow

1. The API Service accepts seed URLs and creates a crawl through the Frontier Service's internal HTTP API.
2. Frontier stores new URLs and publishes a `fetch.url` message for each accepted URL.
3. Fetcher consumes the message and first acquires Redis origin permission. If permission infrastructure is temporarily unavailable, it sends the unchanged message to the 5-second broker retry bucket without allocating a new attempt. Otherwise it claims a Frontier HTTP lease, renews that lease while fetching, downloads the page within the configured response-size limit, stores its raw HTML in object storage, and submits `page.fetched` with `content_ref`, `fetch.retry_requested` for a retryable fetch-execution failure, or `page.failed` for a final failure through the same HTTP lease API.
4. Frontier accepts a submit only while the presented owner token holds the current, unexpired lease under the URL row lock. It applies the result and writes its broker event to the transactional outbox in the same transaction. For a retry request it alone allocates the next attempt, selects a retry bucket from `suggested_delay_seconds`, and writes the delayed `fetch.url` event through its outbox. A stale submit is rejected.
5. Content consumes successful pages, reads raw HTML from object storage using `content_ref`, extracts content and links, saves content data, and indexes the page.
6. Content publishes `links.extracted` and `page.processed`.
7. Frontier saves graph edges, admits only new URLs, and marks processed pages as fetched.
8. The API Service retrieves search and page data from Content's internal HTTP API and crawl status from Frontier.

The API allows up to 0.5 seconds for Redis admission and 9.5 seconds for an internal HTTP request. Frontier crawl and Content read operations have an 8-second deadline, including at most 2 seconds to acquire a database connection; Content search limits Elasticsearch to 7 seconds. API does not retry crawl creation: after a timeout a transaction might already be committed. Check status if the crawl ID is known; otherwise operator investigation is required before deciding whether to resubmit, which can create a duplicate.

## Technology Choices

| Technology | Role | Reason                                                                                   |
|---|---|------------------------------------------------------------------------------------------|
| Python 3.12+ | Service runtime | Shared language and mature async ecosystem                                               |
| FastAPI | HTTP APIs | Typed request models, OpenAPI, async support                                             |
| Pydantic | API and message contracts | Strict validation at service boundaries                                                  |
| aiohttp | Outbound HTTP | Async client, connection pools, timeouts, streaming responses                            |
| aio-pika | RabbitMQ client | Async AMQP producer and consumer support                                                 |
| SQLAlchemy async + asyncpg | PostgreSQL access | Typed models, migrations, async database access                                          |
| Alembic | Schema migrations | Versioned, reviewable database migrations                                                |
| PostgreSQL | Authoritative data | URL uniqueness, crawl state, graph edges, page metadata                                  |
| Elasticsearch | Content search index | Full-text search, relevance scoring, highlighting                                        |
| Redis | Fetcher and API coordination | Atomic origin policy and shared API rate limits |
| aioboto3 + S3-compatible object storage | Raw fetched content | Async S3 client; keeps raw HTML out of RabbitMQ; MinIO provides the local implementation |
| selectolax | HTML parsing | Fast, lightweight HTML parsing                                                           |
| Docker Compose | Local and single-host deployment | Reproducible service and infrastructure startup                                          |
| uv | Dependency management | Independent lock files and virtual environments per service                              |

## RabbitMQ

The broker uses durable topic exchanges named `crawler.topic`, `crawler.retry`, and `crawler.dlx`. `crawler.topic` routes normal work, `crawler.retry` routes delayed `FetchUrlEvent` retries, and `crawler.dlx` routes dead-lettered messages to per-event DLQ queues.

| Exchange or routing key | Queue | Producer | Consumer | Payload |
|---|---|---|---|---|
| `fetch.url` | `fetch.url.queue` | Frontier | Fetcher | `crawl_id`, `url_id`, `url`, `depth`, `fetch_attempt` |
| `crawler.retry` | `fetch.url.retry.5s.delay.queue` | Fetcher or Frontier | RabbitMQ retry topology | Unchanged `FetchUrlEvent` for a Fetcher pre-start delivery retry, or a `FetchUrlEvent` for a new Frontier-allocated attempt when Frontier selects this bucket for a suggested delay of at most 5 seconds; published with routing key `fetch.url.retry.5s`, then dead-lettered after a 5-second TTL to `crawler.topic` with routing key `fetch.url` |
| `crawler.retry` | `fetch.url.retry.30s.delay.queue` | Frontier | RabbitMQ retry topology | `FetchUrlEvent` for a new Frontier-allocated attempt; routing key `fetch.url.retry.30s`; 30-second TTL then routes to `fetch.url` |
| `crawler.retry` | `fetch.url.retry.2m.delay.queue` | Frontier | RabbitMQ retry topology | `FetchUrlEvent` for a new Frontier-allocated attempt; routing key `fetch.url.retry.2m`; 2-minute TTL then routes to `fetch.url` |
| `crawler.retry` | `fetch.url.retry.10m.delay.queue` | Frontier | RabbitMQ retry topology | `FetchUrlEvent` for a new Frontier-allocated attempt; routing key `fetch.url.retry.10m`; 10-minute TTL then routes to `fetch.url` |
| `page.fetched` | `page.fetched.content.queue` | Frontier outbox | Content | URL identity, status, content type, and object-storage `content_ref` |
| `links.extracted` | `links.extracted.queue` | Content | Frontier | Source URL identity and extracted links |
| `page.processed` | `page.processed.queue` | Content | Frontier | URL identity, page identity, processing outcome |
| `page.failed` | `page.failed.queue` | Frontier outbox or Content | Frontier | URL identity, pipeline stage, error category, and `fetch_attempt`; Frontier consumes Content-stage failures only |

Every message includes `event_id`, `crawl_id`, and `created_at`. Events in the current fetch pipeline also include `fetch_attempt`, which identifies the Frontier-allocated fetch execution and lets consumers reject stale results. A temporary failure before the HTTP lease claim does not increment it. Consumers acknowledge a message only after their local state is saved. A message may be delivered more than once, so all consumers must be idempotent. `page.fetched` contains metadata and an opaque object-storage reference; RabbitMQ never transports raw HTML.

Messages that are rejected or otherwise dead-lettered by processing queues are routed to per-event dead-letter queues. Delivery retries are independent of `fetch_attempt`. The dead-letter queue is monitored and can be replayed after the underlying issue is fixed.

## Services

### API Service

The API Service is the public entry point. It has no crawler business state of its own.

Responsibilities:

- Create a crawl from one or more seed URLs.
- Return crawl status and counters.
- Forward search queries to Content.
- Return page metadata and keywords from Content.
- Protect administrative write operations with an API key.

Public read-only search can remain unauthenticated. Creating, stopping, or changing a crawl is an administrative action because it consumes network, queue, and database resources.

Endpoints:

| Method | Path | Description |
|---|---|---|
| `POST` | `/crawls` | Create a crawl from `start_urls` |
| `GET` | `/crawls/{crawl_id}` | Return crawl state and counters |
| `GET` | `/search?q=...` | Search indexed pages, optionally filtered by `crawl_id` |
| `GET` | `/pages/{page_id}` | Return stored page metadata and keywords |

API calls `POST /internal/crawls` and `GET /internal/crawls/{crawl_id}` on Frontier. It calls `GET /internal/search` and `GET /internal/pages/{page_id}` on Content. These calls use aiohttp as an internal asynchronous HTTP client; API does not connect to service databases or Elasticsearch.

Dependencies: FastAPI, Pydantic, aiohttp as the internal HTTP client, Uvicorn, shared contracts.

### Frontier Service

Frontier owns crawl scheduling, URL identity, URL deduplication, and graph storage. It is the only service allowed to decide whether a URL becomes a fetch task.

Responsibilities:

- Create and track crawl runs.
- Normalize and validate URLs.
- Apply scope, depth, and crawl-size limits.
- Store URL nodes and link edges.
- Publish fetch tasks for newly discovered URLs.
- Consume links, processing results, retry requests, and failures.
- Manage fetch leases and recover abandoned fetch attempts.
- Expose internal endpoints for crawl creation and status.

Dependencies: FastAPI, SQLAlchemy async, asyncpg, Alembic, aio-pika, shared contracts.

### Fetcher Service

Fetcher is a horizontally scalable worker. It receives a URL and returns an HTTP result. It does not decide which URLs to crawl and does not parse HTML.

Responsibilities:

- Consume `fetch.url` messages.
- Fetch a URL with aiohttp.
- Enforce outbound HTTP safety controls.
- Enforce a maximum response size before accepting a response.
- Store accepted HTML in object storage under a deterministic object key.
- Acquire Redis origin permission before claiming the Frontier HTTP lease; renew it while the outbound HTTP attempt is active.
- Submit `page.fetched`, `fetch.retry_requested`, or `page.failed` through the owner-token checked HTTP lease API. Fetcher never increments `fetch_attempt` or publishes to the primary `fetch.url` route.
- Classify transient errors and calculate a suggested delay using exponential backoff, jitter, and `Retry-After`.

Dependencies: aiohttp, aio-pika, Pydantic, pydantic-settings, redis-py, aioboto3, shared contracts.

Multiple Fetcher containers can consume the same queue. RabbitMQ distributes each fetch message to one consumer.

### Content Service

Content transforms downloaded HTML into application data and search documents.

Responsibilities:

- Consume `page.fetched` messages.
- Read raw HTML from object storage through `content_ref`.
- Extract page title, visible text, canonical URL hint, and hyperlinks.
- Resolve relative links against the fetched page URL.
- Extract and score keywords.
- Store pages and page-keyword relationships in PostgreSQL.
- Index searchable fields in Elasticsearch.
- Publish extracted links, the page processing result, or a final processing failure.
- Expose internal read-only endpoints for search and page details.

Dependencies: FastAPI, Pydantic, Uvicorn, selectolax, SQLAlchemy async, asyncpg, Alembic, Elasticsearch client, aio-pika, aioboto3, shared contracts.

## URL Identity, Deduplication, and Cycles

Hyperlinks create a directed graph. A cycle is valid graph data and must be stored; it must not cause a page to be fetched repeatedly.

```mermaid
flowchart LR
    A[Page A] --> B[Page B]
    B --> A
    B --> C[Page C]
    C --> C
```

In this example, A and B form a cycle and C links to itself. The crawler stores all four edges but fetches A, B, and C only once per crawl.

Frontier normalizes every URL before storing it:

- Allow only `http` and `https` schemes.
- Resolve relative URLs before normalization.
- Remove fragments such as `#section`.
- Lowercase and IDNA-canonicalize the hostname. Remove a DNS trailing dot; validate hostname labels and reject ports in hostname allowlists.
- Remove the default port for the scheme.
- Convert an empty path to `/`, so `http://example.com` and `http://example.com/` have one identity.
- Reject malformed URLs, userinfo, and URLs exceeding the configured size limit.

Frontier uses Pydantic `AnyHttpUrl` for URL parsing and validation. Event contracts also use `AnyHttpUrl`, but they do not apply Frontier's full normalization policy. Frontier percent-encodes Unicode paths and resolves dot segments as part of canonicalization. Query parameter order is preserved; Frontier does not sort or remove parameters because they can change page meaning. It does not equate `/path` and `/path/`. The complete canonical URL is retained; no separate original-input column is currently stored.

Each crawl has an allowed-host policy. By default, only URLs whose normalized hostname exactly matches a seed hostname are eligible for fetching. A newly discovered out-of-scope URL is not persisted and never creates a fetch task or graph edge. An explicit allowlist can extend the policy when a crawl must cover several hosts.

Hostname scope, depth, crawl-size, and per-origin limits are admission limits, not only scheduling limits. A newly discovered URL rejected by one of them is not persisted as a URL node or graph edge and produces no `fetch.url` event; otherwise an unlimited number of rejected links could exhaust Frontier storage. A duplicate of an already admitted URL remains eligible for graph-edge deduplication and does not consume another limit slot.

The `crawl_urls` table has a database constraint:

```sql
UNIQUE (crawl_id, url_digest)
```

The database derives a 32-byte SHA-256 digest from the complete canonical URL. Frontier inserts using `INSERT ... ON CONFLICT DO NOTHING`. A successful insert creates a durable `fetch.url` outbox event. On conflict, Frontier compares complete URL strings before treating the URL as a duplicate and storing an edge. Different strings with the same digest abort admission explicitly.

This database constraint protects against cycles, duplicate links on one page, and races between multiple Content workers.

## Data Storage

### `frontier_db`

| Table | Purpose |
|---|---|
| `crawls` | Crawl ID, seed URLs, persisted per-crawl allowed hosts, and creation timestamp; state and URL counts are derived |
| `crawl_urls` | One normalized URL per crawl, depth, status, fetch lease, and error details |
| `links` | Directed graph edges between source and target URLs in the same crawl; database constraints reject cross-crawl edges |
| `outbox_events` | Durable events waiting for RabbitMQ publisher confirmation |
| `processed_events` | Consumed handler and event IDs; `UNIQUE (consumer_name, event_id)` enforces idempotency |

### Reliable event table schema

`outbox_events` has `event_id` as its primary key, plus required `exchange_name` and `routing_key`, JSON `payload`, `created_at`, nullable `published_at`, `publish_attempts`, and nullable `last_publish_error`. An event is pending while `published_at` is `NULL`; a publisher records the confirmation timestamp only after RabbitMQ confirms receipt.

`processed_events` has a surrogate `id`, `consumer_name`, `event_id`, and `processed_at`, with `UNIQUE (consumer_name, event_id)`. The unique constraint allows different named consumer handlers in one service to process the same incoming event while preventing the same handler from applying it twice.

URL statuses follow this state flow:

```text
queued → fetching → downloaded → fetched
fetching → fetched (out-of-order `page.processed`)
queued, fetching, or downloaded → failed (eligible fetch/content failure)
queued or fetching → queued with a new attempt (retry)
fetching → queued with a new attempt (expired lease)
new URL rejected by scope or limits → `skipped` admission result; no URL row, graph edge, or outbox event is created
```

`downloaded` means that Fetcher successfully stored raw HTML and Frontier released the fetch lease. `fetched` means that Content successfully persisted and indexed the page. An HTTP 200 response alone does not mark a URL as fetched.

### Fetch lease ownership

HTTP `claim` moves a matching `queued` URL to `fetching`, assigns an owner token, and sets `lease_until` using Frontier's configured lease duration and clock. `renew` extends only that owner’s unexpired lease. HTTP `submit` verifies the owner token and current attempt under the URL row lock, applies `page.fetched`, `page.failed`, or `fetch.retry_requested`, and writes the submitted event to the outbox atomically. `page.fetched` moves the leased URL to `downloaded` and clears the lease; `page.processed` moves a matching `queued`, `fetching`, or `downloaded` URL to `fetched`. A Content-stage failure may transition a `downloaded` URL to `failed`. For a retry request Frontier either increments the stored attempt, returns the URL to `queued`, and writes a delayed `fetch.url` outbox event, or marks the URL `failed` when the attempt limit is exhausted. Terminal statuses never regress. A recovery task periodically finds `fetching` rows with expired leases, clears the owner token, allocates the next attempt, and writes it to the Frontier 30-second retry bucket through the same transaction. A worker crash after a successful HTTP claim therefore cannot leave a URL in `fetching` forever.

Fetcher renews its HTTP lease at one third of `FETCH_LEASE_SECONDS` while processing a request. Frontier extends only the unexpired lease held by the presented owner token. If renew reports lease loss, Fetcher cancels safe in-flight operations and does not submit an outcome. The row lock and owner token fence concurrent recovery and stale workers; broker publication is performed only by Frontier’s transactional outbox after a successful submit.

The initial Frontier policy uses a maximum of 3 fetch attempts, a 120-second fetch lease, and a 4,096-character URL limit. These values are validated configuration, not hard-coded scheduling decisions; Frontier reads deployment environment variables at startup.

### `content_db`

| Table | Purpose |
|---|---|
| `pages` | Fetched page metadata, title, extracted text, and HTTP status |
| `keywords` | Normalized keyword dictionary |
| `page_keywords` | Page-to-keyword relationship and score |
| `outbox_events` | Durable events waiting for RabbitMQ publisher confirmation |
| `processed_events` | Consumed handler and event IDs; `UNIQUE (consumer_name, event_id)` enforces idempotency |

PostgreSQL is the authoritative source of truth. Elasticsearch stores a rebuildable search projection of a page: `page_id`, `crawl_id`, `url`, `title`, `text`, and `keywords`. If the index is lost or its mapping changes, Content rebuilds it from `content_db`.

Each service owns its database. Frontier connects only to `frontier_db`; Content connects only to `content_db` and Elasticsearch. API has no direct storage connection and requests data through Frontier and Content internal APIs.

### Object storage

Object storage holds raw HTML snapshots accepted by Fetcher. It is infrastructure, not a crawler business service: production deployments use an S3-compatible provider and local Docker Compose uses MinIO.

Fetcher uploads an accepted response before HTTP-submitting `page.fetched` to Frontier. Frontier publishes the accepted event through its transactional outbox. Its deterministic snapshot key is `crawls/{crawl_id}/urls/{url_id}/fetches/{fetch_attempt}/{digest}.html`, where the SHA-256 digest covers the UTF-8 content type (preceded by its eight-byte big-endian length) and the HTML body. Conditional creation prevents overwriting an existing snapshot. Redeliveries with different content therefore use different references, while identical snapshots reuse the same key. `content_ref` is opaque; it never exposes the storage endpoint, bucket credentials, or a presigned URL in RabbitMQ.

Fetcher and Content use `aioboto3` with an async S3 client. The client receives its endpoint and credentials through environment variables, uses Signature Version 4, and forces `addressing_style="path"`. Path-style access works with MinIO's default configuration; virtual-host style would require `MINIO_DOMAIN` and matching DNS configuration. Content reads these objects through the same S3-compatible client using the opaque `content_ref` from the `page.fetched` event, which it persists as part of its resumable processing state. The `minio-init` job creates the private `crawler-raw-content` bucket and reconciles its lifecycle policy to expire raw snapshots after `RAW_CONTENT_RETENTION_DAYS` (30 days by default). Transient object-storage read failures are retried according to the Content retry policy; a confirmed missing object is treated as a processing failure. PostgreSQL remains the authoritative source for processed page data, while Elasticsearch is a rebuildable search projection. Raw HTML is kept in object storage for reprocessing and debugging and is never placed directly in RabbitMQ messages.

## Reliability and Safety Controls

These controls belong to existing services; they do not require additional microservices.

### Fetcher controls

| Control | Behavior |
|---|---|
| Connection pool | One `aiohttp.ClientSession` per process with a configured total connection limit |
| Timeouts | Separate connect, socket-read, and total request timeouts |
| Response limit | Stream the body and stop after the configured maximum size |
| Object upload | Upload accepted HTML before HTTP-submitting `page.fetched`; use a deterministic snapshot key based on `crawl_id`, `url_id`, `fetch_attempt`, content type, and body |
| MIME validation | Process only HTML and XHTML content types |
| Retry classification | Identify retryable connection, timeout, HTTP status, and object-storage failures after a successful HTTP lease claim |
| Exponential backoff | Increase delay after each failure, capped at a configured maximum |
| Jitter | Randomize each retry delay to prevent synchronized retry bursts |
| `Retry-After` | Respect server-provided retry delay when present |
| Rate limit | Enforce a minimum interval between Redis permissions per origin across replicas; limit total HTTP connections per replica |
| Circuit breaker | Open after repeated failures for an origin and allow requests again after cooldown; successful outcomes clear failures and cooldown |
| Redirects | Disable automatic redirects; validate every redirect target before following it |
| SSRF protection | Resolve the hostname, validate every resolved address against blocked ranges immediately before connecting, and repeat this check for every redirect target to resist DNS rebinding |

Fetcher owns outbound HTTP policy. All Fetcher replicas coordinate through Redis:

- An atomic Redis operation enforces a per-origin minimum interval between permissions across all Fetcher replicas. Permission precedes the HTTP request, so this does not guarantee spacing between actual request starts or limit simultaneous requests to the same origin.
- Redis stores the circuit-breaker state, failure count, and cooldown for each origin. After cooldown, requests resume subject to the rate limit; no exclusive probe is reserved. A successful in-flight request can clear an open cooldown.
- A Fetcher acquires origin permission before opening an HTTP connection.
- If Redis is unavailable before the lease claim, Fetcher publishes the unchanged `FetchUrlEvent` to `crawler.retry` with routing key `fetch.url.retry.5s` and acknowledges the original only after broker confirmation. TTL and dead-letter routing return it to `fetch.url.queue` with the same `fetch_attempt`. For a redirect after the lease claim, a deferred origin is retried within the chain deadline; Redis unavailability produces a retryable outcome submitted to Frontier. No request bypasses the Redis permission check.

Fetcher calculates a suggested retry delay only after a retryable fetch-execution failure. Frontier is the sole authority for attempt allocation, retry limits, and publishing the next primary `fetch.url` event. Frontier selects the smallest configured retry bucket that is not shorter than `suggested_delay_seconds`; the current buckets are 5 seconds, 30 seconds, 2 minutes, and 10 minutes, and delays above 10 minutes are capped at 10 minutes. The Fetcher/RabbitMQ delivery loop handles temporary failures before the HTTP lease claim through the 5-second bucket without allocating another attempt. `redis-py` provides an asyncio client, shared connection pool support, and Lua script registration for atomic operations. [redis-py asyncio documentation](https://redis.readthedocs.io/en/stable/examples/asyncio_examples.html).

### Internal service APIs

Frontier exposes `POST /internal/crawls` and `GET /internal/crawls/{crawl_id}`. Content exposes `GET /internal/search` and `GET /internal/pages/{page_id}`. The internal HTTP servers listen on all container interfaces and are reachable from shared service networks; Frontier enforces role-specific credentials on each internal route; the API Service validates the public request, forwards it, and returns the response. Neither API request handler queries a service-owned database or Elasticsearch directly. Docker Compose also separates Frontier/PostgreSQL, Content/PostgreSQL, RabbitMQ, object storage, API/Redis, Fetcher/Redis, and Content/Elasticsearch onto dedicated internal networks. Fetcher joins a non-internal egress network for public website requests. API alone joins a separate non-internal `api_ingress` bridge to publish its port on localhost. This network also permits API outbound connections. API must use its network access only for its service responsibilities and must not fetch crawl URLs or bypass Fetcher's URL and SSRF protections; network-level egress enforcement is required if that separation must be enforced beyond application policy.

### Content controls

- Parse HTML without executing JavaScript.
- Limit the number of extracted links and the size of extracted text.
- Treat HTML, URLs, and headers as untrusted input.
- Store and return text safely; never render source HTML as trusted application HTML.
- Make page persistence idempotent using `url_id` and `UNIQUE (consumer_name, event_id)` in `processed_events`.

### API controls

- Validate URL count, search length, page size, and filter values with Pydantic.
- API checks the administrative key before reading crawl request bodies and limits actual body bytes with `API_MAX_CRAWL_BODY_BYTES` (default 5,242,880; range 1–5,242,880). Invalid UTF-8 returns 400, invalid JSON or data returns 422, and an oversized body returns 413.
- API bounds decoded internal HTTP response bodies while streaming. Defaults are 65,536 bytes for Frontier creation and status, 16,777,216 bytes for Content search, and 4,194,304 bytes for Content page details. Oversized responses return 502. These limits are independently configurable and can reject otherwise valid large Content responses.
- API limits crawl creation to `API_MAX_START_URLS` seed URLs per request (default 100). API and Frontier use the same `MAX_URL_LENGTH` setting for input URLs; Frontier also checks the normalized URL.
- Require `ADMIN_API_KEY` for crawl creation and other write operations. API uses a distinct `API_INTERNAL_SECRET` only for Frontier crawl creation and status. Fetcher uses `FETCHER_INTERNAL_SECRET` only for Frontier lease operations. Frontier verifies both distinct secrets and authorizes each route by role. Missing or invalid credentials return 401; a valid credential for the wrong role returns 403. Missing, blank, or identical server credentials result in 503. Protect the internal network and credential transport; Compose service HTTP is not encrypted. Rotate credentials with a coordinated service restart and never include them in logs.
- Keep service-to-service endpoints on the internal Docker network.
- Avoid logging query parameters that can contain sensitive values.
- API applies per-client fixed-window limits shared across workers and replicas through Redis: 10 crawl creations, 60 searches, and 120 combined page and crawl-status reads per minute by default. It returns 429 with `Retry-After` when a limit is exceeded. The limiter has a shared 10,000-entry capacity and fails closed for new client buckets until a window expires. Health checks are exempt. If Redis is unavailable, limited operations return 503. Redis ACLs isolate API rate-limit keys from Fetcher origin-policy keys. API connects to Redis over a dedicated internal network. The container disables proxy-header processing; a trusted proxy requires an explicit client-IP policy. One Redis instance remains a shared point of failure. Restart after an unexpected Redis crash can lose recent counter updates.

### Broker controls

- Use durable exchanges and queues.
- Publish persistent messages.
- Use manual acknowledgements.
- Configure a dead-letter exchange for each processing queue.
- Use the 5-second, 30-second, 2-minute, and 10-minute retry-delay queues with message TTL and dead-letter routing. Fetcher uses the 5-second bucket for pre-request infrastructure failures and preserves `fetch_attempt`. After `fetch.retry_requested`, Frontier allocates a new attempt, selects a bucket from the suggested delay, and schedules the new task through its outbox.
- Set a bounded prefetch value so one worker does not claim an unlimited number of messages.

## Reliable Event Delivery

### Frontier concurrency and recovery invariants

Every transaction that changes a crawl URL first locks its `crawls` row with
`FOR UPDATE`, then locks existing `crawl_urls` rows, then accesses the incoming
event ledger. A transaction operates on only one crawl. When multiple existing
URL rows must be locked, they are acquired in ascending UUID order. URL admission,
pipeline handlers, retry allocation, and extracted-link
admission follow this order. A newly inserted crawl is transaction-private until
commit and already provides the equivalent exclusion for its seeds.

Lease recovery selects one crawl with expired leases using `FOR UPDATE SKIP
LOCKED`, then rechecks and locks a bounded batch of its expired URLs with `FOR
UPDATE SKIP LOCKED`. It never locks a URL and subsequently waits for a crawl.
All status and attempt predicates are checked after locking. No path holds one
crawl while acquiring another. This excludes cycles between crawl and URL locks;
different crawls can progress independently. The deliberate tradeoff is serialized
state changes within one crawl. Outbox publishing locks only outbox rows and never
acquires crawl or URL locks.

For every pipeline event, the crawl and URL identities must agree and
`event.fetch_attempt` must equal the stored attempt. Older attempts are recorded
as ignored without changing URL state or publishing work. Future/unallocated
attempts and unknown identities are permanent invalid events, sent to the DLQ.
One retry allocation changes the URL and inserts exactly one outbox event in the
same transaction; a final attempt becomes `failed` without an outgoing fetch.

### Frontier result delivery order

Fetcher outcomes do not enter Frontier through RabbitMQ consumers. A Fetcher
must first obtain an HTTP `claim`; it then submits exactly one terminal outcome
through HTTP with that owner token. Frontier verifies current attempt, ownership,
and an unexpired lease under the Crawl -> CrawlUrl row locks. Applying the
outcome and writing its `crawler.topic` outbox event are one transaction, so a
lost HTTP response is safe to retry with the same `event_id`. A stale owner
cannot publish a result or allocate a retry.

RabbitMQ delivery order matters only for Content events after Frontier has
accepted `page.fetched`: `links.extracted`, `page.processed`, and Content-stage
`page.failed` each have idempotent consumers. `page.failed.queue` is retained
for the Content-stage failure path. A broker `page.failed(stage=FETCH)` is
ignored and cannot bypass the HTTP lease API. Older attempts are ignored;
future attempts and unknown identities go to the DLQ. Duplicate Content events
have no repeated effects.

`links.extracted` for the current attempt preserves graph data from `queued`,
`fetching`, `downloaded`, `fetched`, or `failed`. From `queued` or `fetching`, this
Content event establishes `downloaded` and clears the fetch lease: extraction
requires a downloaded page, but does not itself establish completed processing.
From a terminal status it adds graph data without changing that status. Receiving
`page.processed` or a final failure first must not discard useful links. Older
attempts still cannot admit links. Source depth plus one, scope, and admission
limits remain authoritative; all links, admissions, outgoing work, and the event
marker commit in one transaction.

### Consumer failures and background readiness

Consumer processing has at most three attempts per delivery, with bounded
exponential delay between temporary failures. These are delivery attempts, never
fetch attempts. Invalid contracts and permanent processing errors go directly to
the event-specific DLQ; exhausted temporary errors go there too. Frontier explicitly
publishes the original body to `crawler.dlx` as a persistent mandatory message on
a channel with publisher confirms and return exceptions enabled. It acknowledges
the original only after `Basic.Ack` confirms the transfer. Broker rejection through
the default classic-queue DLX alone is not treated as a confirmed transfer.
If transfer fails, the original is not acknowledged; it is requeued after a bounded
delay. Transport recovery may continue while the broker is unavailable, without
allocating fetch attempts or discarding the original. A crash between confirmation
and original acknowledgement may duplicate a DLQ entry, which is acceptable.

Outbox and lease-recovery loops retry temporary database/broker failures with
exponential delay capped at 30 seconds, until shutdown. Readiness requires a
successful database probe, a connected RabbitMQ channel with all three live consumer
tags (`links.extracted`, `page.processed`, and `page.failed`), and healthy publisher,
recovery, and subscription-monitor workers. Repeated
temporary failures keep readiness unsuccessful until recovery. Unexpected task
failure is surfaced and never reported healthy. Shutdown signals workers, cancels
the monitor and consumer registrations, then allows a bounded worker drain before
cancelling remaining tasks. Consumer cancellation is sequential, so this is not a
single global shutdown deadline.

### Long URL identity storage

The complete canonical URL remains authoritative. PostgreSQL stores
`normalized_url VARCHAR(16384)` and `url_digest BYTEA NOT NULL`, with
`UNIQUE (crawl_id, url_digest)`, a 32-byte length check, and a consistency check
against `sha256(convert_to(normalized_url, 'UTF8'))`. A `BEFORE INSERT OR UPDATE`
trigger always derives the digest in PostgreSQL. It is not a generated column:
PostgreSQL 17 marks `convert_to` STABLE rather than IMMUTABLE.

On a digest conflict Frontier reads the stored full URL under its crawl lock.
Equal strings are duplicates; different strings raise an explicit identity
collision error and roll back, never merging records or silently skipping a URL.
Thus concurrent inserts cannot create duplicate URL identities or duplicate fetch
work. The 16,384-character storage ceiling is the maximum supported policy value;
the configured URL limit (4,096 by default) still applies to input and canonical
representations.

The initial schema creates this identity representation directly. Any future
migration that changes URL identity must preflight existing lengths, digest
conflicts, and canonicalization merges, then abort with diagnostics rather than
deleting data. Existing IDs, edges, attempts, and pending events must survive
such a migration. Ambiguous identity merges require an explicit data-resolution
procedure, not automatic deduplication.

Publishing a message after a successful database commit is not sufficient. A process can stop after the commit and before publishing, leaving a URL or extracted link permanently undispatched.

Frontier and Content use the transactional outbox pattern:

1. A service performs its business update and inserts an `outbox_events` row in the same PostgreSQL transaction.
2. An outbox publisher loop reads unpublished rows.
3. It publishes a durable RabbitMQ message with publisher confirms enabled.
4. Only after RabbitMQ confirms receipt does it mark the outbox row as published.
5. If the process stops at any point, the publisher retries the same `event_id`.

Both services keep their own `processed_events` table. Its unique constraint is `UNIQUE (consumer_name, event_id)`, allowing independently named handlers in the same service while preventing one handler from applying the same event twice. A consumer records the event and its PostgreSQL changes in one transaction. Redelivery never duplicates those writes or outgoing events. When an event also has an unfinished external effect, such as Elasticsearch indexing, its stored processing state lets the consumer resume that effect before acknowledging the message.

### Frontier delivery flow

```text
transaction
├── insert crawl_urls row
├── insert graph edge, if present
└── insert fetch.url outbox event
    ↓ commit
outbox publisher → RabbitMQ publisher confirm → mark event published
```

An existing URL can have an unpublished outbox event, so duplicate URL admission never loses a task after a process failure.

### Content delivery flow

```text
consume page.fetched
    ↓
transaction: save page, keywords, processed_events, and mark indexing pending
    ↓
index the page in Elasticsearch with page_id as a deterministic document ID
    ↓
transaction: mark page indexed and insert links.extracted and page.processed outbox events
    ↓
ack page.fetched
```

If Content stops before the final acknowledgement, RabbitMQ redelivers `page.fetched`. The handler finds the durable pending state and resumes indexing or final event creation. Database writes and outgoing events are idempotent, and Elasticsearch receives an idempotent document upsert using the same page ID.

## Repository Layout and Environments

The repository is a monorepo. It keeps related services and deployment configuration together while preserving independent service builds.

```text
WebCrawler/
├── docker-compose.yml
├── README.md
├── docs/
│   └── architecture.md
├── shared-contracts/
│   ├── pyproject.toml
│   └── src/crawler_contracts/
├── services/
│   ├── api-service/
│   │   ├── pyproject.toml
│   │   ├── uv.lock
│   │   ├── Dockerfile
│   │   └── src/crawler_api/
│   ├── frontier-service/
│   │   ├── pyproject.toml
│   │   ├── uv.lock
│   │   ├── Dockerfile
│   │   └── src/crawler_frontier/
│   ├── fetcher-service/
│   │   ├── pyproject.toml
│   │   ├── uv.lock
│   │   ├── Dockerfile
│   │   └── src/crawler_fetcher/
│   └── content-service/
│       ├── pyproject.toml
│       ├── uv.lock
│       ├── Dockerfile
│       └── src/crawler_content/
└── tests/
```

Each service has its own `pyproject.toml`, `uv.lock`, and `.venv`. The service dependencies are isolated. `shared-contracts` is a local editable dependency containing only Pydantic message models.

Run commands from the selected service directory:

```powershell
cd services/frontier-service
uv sync --all-groups
uv run pytest
```

## Delivery Plan

The plan is ordered so that each change produces a runnable, reviewable result.

### 0. Architecture and contracts

Fix the cross-service rules before implementing a worker.

1. Define a base Pydantic envelope for every RabbitMQ event, including `event_id`, `crawl_id`, `url_id`, `fetch_attempt`, and `created_at`.
2. Record the URL state machine, fetch lease rules, retry limits, allowed-host policy, and safe URL-normalization rules in tests and configuration.
3. Define the outbox and `processed_events` schemas, including `UNIQUE (consumer_name, event_id)`.
4. Define opaque `content_ref` object-key rules and set `HTTP_MAX_BODY_BYTES` for Fetcher response limits; verify that `page.fetched` never carries raw HTML.

### 1. Service foundation

Create the Docker Compose environment and service containers.

1. Add Dockerfiles for all four services.
2. Add `docker-compose.yml` with PostgreSQL, RabbitMQ, Redis, MinIO, Elasticsearch, and the services.
3. Create `frontier_db` and `content_db`.
4. Implement the approved Pydantic message models in `shared-contracts`.
5. Create the `crawler.topic` exchange, queues, bindings, retry-delay and dead-letter exchanges, publisher confirms, and health checks.
6. Create the private raw-content bucket and lifecycle policy in MinIO.
7. Verify every container starts and can reach only its required dependencies.

### 2. Frontier Service

Build the source of truth for URL scheduling.

1. Add SQLAlchemy models and Alembic migrations for crawls, URLs, links, fetch leases, outbox events, and processed events.
2. Implement URL normalization, allowed-host policy, and validation tests first.
3. Configure Frontier runtime PostgreSQL access: require `DATABASE_URL`, create the process-owned async engine and bounded connection pool, create `async_sessionmaker` with `expire_on_commit=False`, and dispose the engine through the FastAPI lifespan. Provide one session per internal HTTP request and a PostgreSQL readiness check. Alembic continues to use the same `DATABASE_URL` independently of the running application.
4. Implement crawl creation and URL admission.
5. Add the unique URL constraint and tests for duplicate links and cyclic graphs.
6. Write a `fetch.url` outbox event in the same transaction as every admitted URL.
7. Add the outbox publisher with RabbitMQ publisher confirms.
8. Expose idempotent HTTP `claim`, `renew`, and `submit` lease operations. `submit` releases the fetch lease and writes `page.fetched`, `fetch.retry_requested`, or `page.failed` through the transactional outbox. Only Frontier allocates a new `fetch_attempt` and schedules the next primary `fetch.url` event.
9. Implement expired-lease recovery through the retry-delay queue.
10. Add depth, page-count, and per-origin limits.
11. Expose internal crawl creation and status endpoints.

### 3. Fetcher Service

Build the scalable and safe HTTP worker.

1. Implement the `fetch.url` consumer.
2. Create a reusable aiohttp session and configured connection pool.
3. Implement URL/IP validation, response size limits, MIME validation, and timeouts.
4. Add manual redirect handling and validate each target.
5. Add retry classification, exponential backoff, jitter, and `Retry-After` handling to calculate `suggested_delay_seconds` for `fetch.retry_requested` after a retryable fetch-execution failure. Route pre-request infrastructure failures through `crawler.retry` with routing key `fetch.url.retry.5s` without changing `fetch_attempt`.
6. Add Redis-backed per-origin rate limiting and circuit breaking with an atomic Lua script.
7. Acquire Redis origin permission, then HTTP-claim and renew the Frontier lease during fetch execution; upload accepted HTML to object storage with a deterministic key and HTTP-submit `page.fetched` with `content_ref` on success, `fetch.retry_requested` for retryable fetch-execution failures, or `page.failed` for final failures. Route temporary pre-request infrastructure failures through `crawler.retry` with routing key `fetch.url.retry.5s` and the unchanged message. Never allocate a new attempt or publish to the primary `fetch.url` route.
8. Add tests with a local HTTP fixture for success, 404, timeout, 429, redirect, oversized response, blocked private IP, object-upload failure, and multiple replicas sharing one origin policy.

### 4. Content Service

Build content extraction and indexing.

1. Add PostgreSQL migrations for pages, keywords, page-keyword relationships, outbox events, and processed events.
2. Create the Elasticsearch index mapping.
3. Consume `page.fetched` idempotently, load raw HTML through `content_ref`, and persist a resumable processing state.
4. Resolve relative URLs using the source page URL.
5. Implement keyword scoring and persistence.
6. Index the page in Elasticsearch.
7. Persist outgoing `links.extracted`, `page.processed`, and final `page.failed` events through the transactional outbox.
8. Add the outbox publisher and internal search and page-detail endpoints.
9. Add idempotency tests for repeated messages, missing objects, and redelivery after an interrupted publish.

### 5. API Service

Expose crawler control and search.

1. Add FastAPI application, health endpoint, and OpenAPI metadata.
2. Implement authenticated crawl creation through Frontier's internal API.
3. Implement crawl status retrieval through Frontier's internal API.
4. Implement search through Content's internal API.
5. Add result pagination, bounded page size, and search result highlighting.
6. Add page metadata and keywords retrieval through Content's internal API.
7. Test authorization for write operations and public read-only search behavior.

### 6. End-to-end reliability

Verify the full pipeline before deployment.

1. Create a controlled test site with duplicate links, cycles, redirects, and failure cases.
2. Run an end-to-end crawl through Docker Compose.
3. Verify that cyclic URLs are fetched once and all graph edges are stored.
4. Verify retries, dead-letter routing, Redis-backed rate limits, and circuit breaker behavior.
5. Run multiple Fetcher replicas and verify that the origin policy still holds.
6. Verify that a stop between a database commit and RabbitMQ publish is recovered by the outbox publisher.
7. Add structured logs, metrics, and dashboards for queue depth, request latency, error rate, retry count, and indexed document count.
8. Document deployment variables, operational limits, and recovery procedures in the root README.

## Operational Configuration

All runtime configuration is supplied through environment variables. Secrets are never committed.

| Variable | Used by | Purpose |
|---|---|---|
| `DATABASE_URL` | Frontier, Content | Service-specific PostgreSQL connection string |
| `DATABASE_POOL_SIZE` | Frontier, Content | Persistent connections per service process; default `5` |
| `DATABASE_MAX_OVERFLOW` | Frontier, Content | Temporary connections beyond the pool size; default `10` |
| `DATABASE_POOL_TIMEOUT_SECONDS` | Frontier, Content | Maximum wait for an available database connection; default `30` |
| `RABBITMQ_URL` | Frontier, Fetcher, Content | RabbitMQ connection string |
| `ELASTICSEARCH_URL` | Content | Elasticsearch connection string |
| `ELASTICSEARCH_INDEX` | Content | Name of the active Elasticsearch index, required for managed startup and the rebuild CLI |
| `ELASTICSEARCH_INDEX_UUID` | Content | Expected index UUID, required only by the managed service to verify index identity |
| `REDIS_URL` | Fetcher | Shared origin policy state |
| `API_REDIS_HOST` | API | Redis host for shared API rate limits |
| `API_REDIS_PASSWORD` | API, Redis | Separate API Redis ACL credential |
| `OBJECT_STORAGE_ENDPOINT` | Fetcher, Content | S3-compatible storage endpoint; MinIO locally |
| `OBJECT_STORAGE_ACCESS_KEY` | Fetcher, Content | Object-storage access key |
| `OBJECT_STORAGE_SECRET_KEY` | Fetcher, Content | Object-storage secret key |
| `OBJECT_STORAGE_BUCKET` | Fetcher, Content | Private bucket for raw fetched HTML |
| `RAW_CONTENT_RETENTION_DAYS` | MinIO init job | Raw HTML retention period; default `30` days |
| `ADMIN_API_KEY` | API | Protect crawler write operations |
| `API_INTERNAL_SECRET` | API, Frontier | API-role service credential for Frontier crawl endpoints |
| `FETCHER_INTERNAL_SECRET` | Fetcher, Frontier | Fetcher-role service credential for Frontier lease endpoints |
| `API_FRONTIER_CREATE_MAX_RESPONSE_BYTES` | API | Maximum decoded Frontier creation response; default `65536` bytes |
| `API_FRONTIER_STATUS_MAX_RESPONSE_BYTES` | API | Maximum decoded Frontier status response; default `65536` bytes |
| `API_CONTENT_SEARCH_MAX_RESPONSE_BYTES` | API | Maximum decoded Content search response; default `16777216` bytes |
| `API_CONTENT_PAGE_MAX_RESPONSE_BYTES` | API | Maximum decoded Content page response; default `4194304` bytes |
| `API_MAX_CRAWL_BODY_BYTES` | API | Maximum crawl request body bytes; default `5242880`; range 1–5242880 |
| `API_MAX_START_URLS` | API | Maximum seed URLs in one crawl creation request; default `100` |
| `API_RATE_CREATE_PER_MINUTE` | API | Crawl creation requests per client per minute; default `10` |
| `API_RATE_SEARCH_PER_MINUTE` | API | Search requests per client per minute; default `60` |
| `API_RATE_READ_PER_MINUTE` | API | Combined page and crawl-status reads per client per minute; default `120` |
| `FETCH_CONCURRENCY` | Fetcher | Maximum parallel HTTP requests per replica |
| `HTTP_CONNECT_TIMEOUT_SECONDS` | Fetcher | Connection timeout |
| `HTTP_READ_TIMEOUT_SECONDS` | Fetcher | Socket read timeout |
| `HTTP_TOTAL_TIMEOUT_SECONDS` | Fetcher | Total timeout for each HTTP request, including body reading; default `60` |
| `HTTP_CHAIN_TIMEOUT_SECONDS` | Fetcher | Overall deadline for DNS, redirects, admission and response reading; default `120` |
| `HTTP_MAX_BODY_BYTES` | Fetcher | Maximum response size; default `5 MiB`, maximum `50 MiB` |
| `ORIGIN_REQUESTS_PER_SECOND` | Fetcher | Per-origin request rate |
| `CIRCUIT_BREAKER_FAILURE_THRESHOLD` | Fetcher | Consecutive failures before cooldown |
| `MAX_CRAWL_DEPTH` | Frontier | Maximum URL depth from a seed (seeds are depth `0`); URLs at the limit are admitted and those beyond it are skipped; default `5` |
| `MAX_URLS_PER_CRAWL` | Frontier | Maximum non-skipped URLs per crawl; default `10,000` |
| `MAX_URLS_PER_ORIGIN` | Frontier | Maximum non-skipped URLs per origin in one crawl; default `1,000` |
| `MAX_FETCH_ATTEMPTS` | Frontier | Maximum number of fetch attempts per URL; default `3` |
| `FETCH_LEASE_SECONDS` | Frontier, Fetcher | Lease duration after HTTP `claim`; default `120` |
| `OUTBOX_POLL_INTERVAL_SECONDS` | Frontier | Interval for polling unpublished outbox events; default `1` |
| `LEASE_RECOVERY_POLL_INTERVAL_SECONDS` | Frontier | Interval for recovering expired fetch leases; default `5` |
| `MAX_URL_LENGTH` | API, Frontier | Maximum accepted URL length; default `4096` |

## Acceptance Criteria

- All services start with Docker Compose and expose health checks.
- Each service has an independent lock file and virtual environment.
- A seed URL creates a fetch task.
- A page with a cyclic link graph terminates without duplicate fetches.
- New URLs outside the persisted per-crawl host policy or admission limits are not stored and never create a fetch task or graph edge; duplicates of admitted nodes preserve graph edges.
- A Fetcher crash after HTTP `claim` is recovered after its lease expires, and stale results from the expired fetch attempt do not change the current URL state.
- Extracted links appear as graph edges in `frontier_db`.
- Extracted keywords appear in `content_db`.
- Raw HTML is stored outside RabbitMQ and Content reads it through `content_ref`.
- Indexed text is searchable through the API.
- Elasticsearch can be rebuilt from the authoritative content data.
- Transient fetch-execution failures use bounded retry with exponential backoff and jitter.
- Temporary pre-request infrastructure failures are retried through `crawler.retry` with routing key `fetch.url.retry.5s`, without changing `fetch_attempt`.
- Retryable fetch-execution failures produce `fetch.retry_requested`; only Frontier allocates the next `fetch_attempt`, selects the delay bucket, and publishes the next primary `fetch.url` event.
- Per-origin rate limits and circuit breakers apply across Fetcher replicas.
- Private and internal network targets are rejected before a fetch is attempted.
- Failed messages are visible in a dead-letter queue instead of being retried indefinitely.
- Service-owned data is accessed only through the owning service's internal API.
- A stopped publisher eventually delivers every committed outbox event at least once; consumers make redelivery safe through idempotency.
