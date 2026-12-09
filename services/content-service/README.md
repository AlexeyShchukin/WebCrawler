# Content Service

Consumes fetched HTML pages, extracts text, links, and keywords, persists content data, and indexes pages in Elasticsearch. It also exposes internal read-only search and page-detail endpoints for the API Service.

`CONTENT_MAX_KEYWORDS` limits the number of keywords extracted per page. It accepts values from 1 to 1000 and defaults to 50. This setting does not truncate keywords already stored for previously processed pages.

## Outbox retry state

Pending events with a temporary publication error are retried individually, with exponential delays capped at 30 seconds. A bad route therefore does not prevent other ready events from being published. An event whose exchange is not configured or whose payload cannot be serialized is retained with `failed_at` and `last_publish_error` set; it requires operator review.

After correcting the cause, an operator can re-enable one retained event in `content_db` using its known event ID:

```sql
UPDATE outbox_events
SET failed_at = NULL, next_attempt_at = NULL, last_publish_error = NULL
WHERE event_id = :event_id AND published_at IS NULL AND failed_at IS NOT NULL;
```

Publication is at least once; downstream consumers must remain idempotent.

## Internal read API

These read-only endpoints are intended for the API Service on the internal network. The current application factory accepts a Content PostgreSQL session factory and a search client; managed startup and readiness are implemented in stage S9. The public API Service is not implemented by this contract.

- `GET /internal/search?q=...&limit=20&offset=0&crawl_id=<uuid>` searches the Content Elasticsearch projection. The trimmed query must contain 1–500 characters; a fully double-quoted query searches a phrase and an empty quoted phrase is invalid. `limit` is 1–100, `offset` is nonnegative, and their sum must not exceed 10,000. The optional `crawl_id` restricts results to one crawl. The JSON response contains `items`, `total`, `limit`, and `offset`; each item contains `page_id`, `crawl_id`, `url`, `title`, `score`, and optional `highlights`. Highlights are currently `null`.
- `GET /internal/pages/{page_id}` reads Content PostgreSQL and returns indexed page metadata and ordered keyword/score pairs. Missing, incomplete, and failed pages return 404. Raw HTML, extracted page text, object-storage references, and internal diagnostics are not included.

Invalid parameters return 422. An unavailable required backend returns 503 with a sanitized message; a search document missing required fields returns a sanitized 500. Search depends on Elasticsearch, while page details depend on PostgreSQL; neither endpoint silently falls back to the other backend. Indexed results are near-real-time and may not appear until Elasticsearch refreshes its index.

Titles, URLs, keywords, and any future highlight content originate from untrusted pages. Consumers that render these strings in HTML must escape them for their output context.


## Search index rebuild procedure

**Status:** The rebuild command creates or resumes a target and validates it. Deployment activation and rollback remain separate operator procedures.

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
5. After successful validation, record the concrete index name and `index.uuid` printed by the command. Keep the freeze in place through cutover. Activation with that verified identity and deployment rollback/recovery require the PV5 lifecycle and rehearsal; do not treat this command's success as completing those operations.

This procedure does not automatically delete indices, purge queues, or change page processing state. Deployment wiring remains to be implemented and verified in S9 before this procedure is used.
