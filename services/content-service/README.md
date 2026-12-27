# Content Service

Consumes fetched HTML pages, extracts text, links, and keywords, persists content data, and indexes pages in Elasticsearch. It also exposes internal read-only search and page-detail endpoints for the API Service.

`CONTENT_MAX_KEYWORDS` limits the number of keywords extracted per page. It accepts values from 1 to 1000 and defaults to 50. This setting does not truncate keywords already stored for previously processed pages.

Internal API operations used by the public API have an 8-second deadline, including at most 2 seconds to acquire a PostgreSQL connection. Timeout cancellation rolls back unfinished transactions; an interrupted commit can have an uncertain outcome. Content search additionally limits Elasticsearch to 7 seconds. These limits do not change background worker pool settings.

## Configuration and startup

Managed startup requires a migrated `content_db`, the separately provisioned `content_runtime` and `content_migrator` logins, and a previously validated concrete Elasticsearch index. Use the existing privileged Content bootstrap after revision `0002` to transfer ownership before upgrading to `0003`; provision passwords through the deployment's secret mechanism. The migration job runs as `content_migrator`, while Content runs as `content_runtime`. Never use the bootstrap credentials for the runtime service. The bootstrap is not run automatically by Compose.

Managed startup also requires Elasticsearch's effective `action.auto_create_index` to be `false`. Compose supplies this setting, but existing persistent or transient cluster settings take precedence and must be cleared or changed by the Elasticsearch operator. A matching index template must not allow automatic creation or define a data stream. Startup checks these settings and fails closed; the Elasticsearch credentials need permission to read cluster settings and index templates. Keep these settings and templates protected from changes while Content is running. Automatic creation is disabled for the whole Compose Elasticsearch cluster; explicit rebuild and provisioning can still create indices.

Copy the repository `.env.example` to `.env` and set the service credentials, `ELASTICSEARCH_INDEX` and the matching verified `ELASTICSEARCH_INDEX_UUID`. These values are required; the sample UUID is a placeholder, not a validated index. The managed search client does not create a missing index. Once prerequisites are provisioned, start the existing dependencies and Content from the repository root:

```text
docker compose --env-file .env --profile services up -d postgres rabbitmq-init minio-init elasticsearch
docker compose --env-file .env --profile services up -d content
```

Compose waits for the migration job and dependency initializers before starting Content. Initial bootstrap, index provisioning and the deployment cutover require operator action.

| Setting | Default / requirement |
| --- | --- |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `CONTENT_DATABASE_HOST`, `CONTENT_DATABASE_PORT`, `CONTENT_DATABASE_NAME` | Component-built PostgreSQL URL; Compose supplies separate role credentials, `postgres:5432` and `content_db`. `DATABASE_URL`, if supplied, takes precedence. |
| `RABBITMQ_USER`, `RABBITMQ_PASSWORD`, `RABBITMQ_HOST`, `RABBITMQ_PORT` | Component-built broker URL; Compose supplies credentials and `rabbitmq:5672`. `RABBITMQ_URL`, if supplied, takes precedence. |
| `ELASTICSEARCH_URL`, `ELASTICSEARCH_INDEX`, `ELASTICSEARCH_INDEX_UUID` | Endpoint and verified concrete index identity; name and UUID are required for managed startup. |
| `ELASTICSEARCH_REQUEST_TIMEOUT_SECONDS` | `10`; transport retries are disabled. |
| `OBJECT_STORAGE_ENDPOINT`, `OBJECT_STORAGE_ACCESS_KEY`, `OBJECT_STORAGE_SECRET_KEY`, `OBJECT_STORAGE_BUCKET` | Required object-storage endpoint, credentials and bucket. |
| `OBJECT_STORAGE_CONNECT_TIMEOUT_SECONDS`, `OBJECT_STORAGE_READ_TIMEOUT_SECONDS`, `OBJECT_STORAGE_TOTAL_TIMEOUT_SECONDS` | `5`, `15`, `30`. |
| `DATABASE_POOL_SIZE`, `DATABASE_MAX_OVERFLOW`, `DATABASE_POOL_TIMEOUT_SECONDS` | `5`, `10`, `30`. |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `1`; retry backoff is capped at 30 seconds. |
| `CONTENT_CONCURRENCY`, `CONTENT_PREFETCH_COUNT` | `4`, `4`; positive values. |
| `CONTENT_MAX_BODY_BYTES`, `CONTENT_MAX_TEXT_CHARS`, `CONTENT_MAX_TITLE_CHARS`, `CONTENT_MAX_LINKS` | `52428800`, `1000000`, `2048`, `1000`. |
| `CONTENT_MAX_KEYWORDS` | `50`; accepted range `1..1000`. |
| `RAW_CONTENT_RETENTION_DAYS` | MinIO initializer policy, default `30` days; it is not a Content application setting. |

Configuration values are read from the process environment. Do not put credentials in command-line arguments or logs. Processing logs include event, crawl and URL IDs, stage, duration, outcome and failure disposition; they do not include source URLs, raw HTML or exception messages.

Raw snapshots can expire according to the object-storage retention policy. A pending page whose extracted state was already committed can resume from PostgreSQL; if the object is missing before extraction is committed, Content records a terminal failure. A new crawl is needed to retry a terminal missing-object or parsing failure. Search remains near-real-time: an indexed document may not be visible until Elasticsearch refreshes.

## Outbox retry state

Pending events with a temporary publication error are retried individually, with exponential delays capped at 30 seconds. A bad route therefore does not prevent other ready events from being published. An event whose exchange is not configured or whose payload cannot be serialized is retained with `failed_at` and `last_publish_error` set; it requires operator review.

After correcting the cause, an operator can re-enable one retained event in `content_db` using its known event ID:

```sql
UPDATE outbox_events
SET failed_at = NULL, next_attempt_at = NULL, last_publish_error = NULL
WHERE event_id = :event_id AND published_at IS NULL AND failed_at IS NOT NULL;
```

Publication is at least once; downstream consumers must remain idempotent.

## Replay a Content DLQ delivery

After investigating and correcting the cause, pause all Content consumers before replaying. Pending infrastructure failures can resume from the original event; replay of a terminal failed generation does not reset it or turn it into a later success. Use a new crawl when terminal failure requires reprocessing. Do not edit the event or allocate a new event ID.

Ensure the durable
`page.fetched.content.queue` and `page.fetched.content.dlq` queues exist and configure `RABBITMQ_URL` using the
deployment's normal secret mechanism. From the Content service environment, run:

```text
uv run python -m crawler_content.messaging.replay
```

Each invocation replays at most one DLQ delivery. It sends the original body and message ID as a persistent message
through the default exchange to `page.fetched.content.queue`, with mandatory routing and publisher confirms. The DLQ
delivery is acknowledged only after confirmation; a return, timeout or lost connection leaves it available for
redelivery. Repeat deliberately for each reviewed delivery, then resume consumers. A lost confirmation can produce
duplicate input deliveries, which Content handles idempotently; do not generate a new event ID or edit the body.

## Internal read API

These read-only endpoints are intended for the API Service on the internal network. The application factory accepts injected adapters; `create_app(managed=True)` instead owns the runtime resources and requires the verified index name and UUID. The image starts the managed application, and Compose waits for `content-migrate` and dependency initialization. Operators are responsible for initial bootstrap, verified index provisioning, cutover and recovery. The public API Service is not implemented by this contract.

- `GET /internal/search?q=...&limit=20&offset=0&crawl_id=<uuid>` searches the Content Elasticsearch projection. The trimmed query must contain 1–500 characters; a fully double-quoted query searches a phrase and an empty quoted phrase is invalid. `limit` is 1–100, `offset` is nonnegative, and their sum must not exceed 10,000. The optional `crawl_id` restricts results to one crawl. The JSON response contains `items`, `total`, `limit`, and `offset`; each item contains `page_id`, `crawl_id`, `url`, `title`, `score`, and optional `highlights`. Highlights contain up to three HTML-escaped title or text fragments with matches marked by `<em>` and `</em>`, or `null` when no bounded fragment is available.
- `GET /internal/pages/{page_id}` reads Content PostgreSQL and returns indexed page metadata and ordered keyword/score pairs. Missing, incomplete, and failed pages return 404. Raw HTML, extracted page text, object-storage references, and internal diagnostics are not included.

Invalid parameters return 422. An unavailable required backend returns 503 with a sanitized message; a search document missing required fields returns a sanitized 500. Search depends on Elasticsearch, while page details depend on PostgreSQL; neither endpoint silently falls back to the other backend. Indexed results are near-real-time and may not appear until Elasticsearch refreshes its index.

Content analyzes at most 1,000,000 characters per highlighted field. This bound affects only highlight generation, not indexed text or search matching: a document matching beyond the bound remains in results and may have `highlights: null`. The Elasticsearch index setting `index.highlight.max_analyzed_offset` must be at least 1,000,000; Content checks it at startup.

Titles, URLs, and keywords originate from untrusted pages and must be escaped for their output context. Highlights contain HTML-escaped text and `<em>` markers; consumers must allow only these markers when rendering HTML.

In managed mode `/health` checks the database, object bucket, validated Elasticsearch identity and live consumer and publisher/monitor tasks. During shutdown, consumer cancellation has up to two five-second operations, worker and delivery drain has ten seconds plus two seconds after cancellation, and each of the four resource cleanup operations has up to five seconds; a timed-out cleanup is cancelled and later resources are still closed. A cleanup operation or worker that suppresses cancellation can remain pending and prevent process exit; an external process stop deadline is needed for that case. Synchronous HTML extraction runs in a child process that is terminated when its delivery is cancelled; abandoned deliveries remain unacknowledged and can be redelivered. Concurrent extractions are bounded by the consumer concurrency setting. Compose gives the service 60 seconds to stop before forced termination; deployment must preserve a comparable external deadline.

## Search index rebuild procedure

**Status:** The rebuild command creates or resumes a target and validates it. Activation and rollback require the operator procedure below.

PostgreSQL `content_db` is authoritative. Rebuilding the Elasticsearch projection requires a maintenance window: Content ingestion and internal search/page-detail endpoints are unavailable while all Content replicas are stopped. Duration depends on the number of indexed pages and indexing throughput. RabbitMQ keeps already published, unacknowledged Content deliveries for redelivery; Frontier's committed outbox retains events that have not yet been published. Keep PostgreSQL, Elasticsearch and RabbitMQ running and healthy during the window.

For a projection-version migration, add `--migration` to the rebuild command. Each invocation must create a new concrete index; an existing or partially populated target cannot be resumed. After any interruption or uncertain creation result, choose another unused target. Without this flag the existing dedicated-target resume behavior remains available, subject to the same write freeze.

1. Record the current `ELASTICSEARCH_INDEX` and deployment configuration. Choose an explicit concrete target distinct from the active index and retain the old index and configuration.
2. Stop admission to every Content replica, drain in-flight processing and stop all consumers and outbox publishers. Freeze other writes to Content PostgreSQL tables and affected Elasticsearch indices. Do not purge RabbitMQ queues; unfinished deliveries must remain available for redelivery.
3. Run the rebuild command with an explicit target and bounded batch size. The command reads committed `indexed` pages and ordered keyword relationships from `content_db`, and writes deterministic page IDs with their PostgreSQL `projection_version` using strict external versioning. It does not read raw objects, change page/ledger/outbox state, or publish events. A version conflict is accepted only when the target ID, version and full document match.

   For **migration**, add `--migration`: every invocation must atomically create a new concrete index. Existing indices, aliases, data streams and the active target are rejected. After an interrupted or ambiguous invocation, start again with a different unused target. Bounded retries inside the same invocation use its newly created index.

   Without `--migration`, the **dedicated-target resume** mode can reuse a compatible target previously marked by the rebuild command, provided the freeze has remained in force. It must not target the active index.

   Set `ELASTICSEARCH_URL` and the same `ELASTICSEARCH_INDEX` used by the deployment. For a nonempty database select an indexed page, a word, and a phrase that should match it through the normal search fields; pass these as the sample. If the entire corpus has no indexed terms, select any indexed page and provide nonempty word and phrase probes; validation verifies that both return zero hits across the index. A mixed corpus requires a searchable sample. Choose non-sensitive search terms because command-line arguments can be visible to local users:

   ```text
   uv run python -m crawler_content.search.rebuild --target-index crawler-pages-v2 --batch-size 100 --sample-page-id <page-uuid> --sample-word <word> --sample-phrase "<phrase>"
   ```

4. The command checks pipeline settings and bulk receipts, refreshes the target, compares its count with indexed PostgreSQL pages, checks every indexed page ID and projection version, verifies the full sample document, and runs both sample searches. For an empty database omit the three sample options. It exits nonzero on any failure. All PostgreSQL and target index writers must remain stopped throughout the rebuild, retries and validation; the command does not enforce this. Keep affected legacy indices frozen as well. If writes resume before a retry, choose a fresh target and begin another maintenance window. Count, ID and version checks do not compare every document's full content.
5. After successful validation, record the concrete index name and `index.uuid` printed by the command. Keep the freeze in place through cutover. Configure every Content replica with that name and UUID; do not treat the rebuild command's success as completing activation or recovery.

The rollback decision is an operator procedure, not an automatic safety gate. A simple rollback is eligible only if all consumers and publishers have remained stopped since the drained checkpoint, no business changes or queue replays occurred, only the recorded migration and isolated target were written, and the previous index was verified usable. Preserve and compare the checkpoint's schema, configuration, page states, ledger and outbox IDs and payloads, and broker/DLQ evidence before restarting anything. An unchanged index UUID alone does not establish that its contents are usable.

Once any consumer or publisher has resumed, simple rollback is closed even when page versions are unchanged. A publisher may have delivered an event whose confirmation was not committed to PostgreSQL. Re-freeze the system and prefer rebuilding forward from current PostgreSQL state. Any exceptional legacy recovery requires reconciliation of the exact checkpoint and current ledger/outbox IDs and payloads against broker/DLQ and Frontier consumption records; if effects cannot be reconciled, do not restart legacy workers or replay from the old checkpoint.

After a rollback to revision `0002`, run the privileged Content bootstrap again before applying `0003` with `content_migrator`. The upgrade revokes the temporary schema privilege needed for function ownership transfer; rerunning the migration without bootstrap will fail.

This procedure does not automatically delete indices, purge queues, or change page processing state. Cutover and rollback have been rehearsed on disposable services; the operator must evaluate the actual deployment checkpoint and side effects before recovery.
