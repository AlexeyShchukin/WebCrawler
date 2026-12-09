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


## Search index rebuild

Stop and drain all Content replicas and freeze writes to Content PostgreSQL and the target Elasticsearch index throughout the rebuild, retries and validation. Retain the active index and pending broker deliveries. Set `ELASTICSEARCH_URL` and `ELASTICSEARCH_INDEX`, then run:

```text
uv run python -m crawler_content.search.rebuild --target-index crawler-pages-v2 --batch-size 100 --sample-page-id <uuid> --sample-word <word> --sample-phrase "<phrase>"
```

The command streams indexed pages and keyword relationships, preserving page IDs and PostgreSQL projection versions. It creates or resumes a dedicated target, checks document count and a representative document and search queries, and does not publish events or change Content state. For an empty database omit the sample options. On failure it returns nonzero; repeat only while the same write freeze remains in place. Activation and rollback are separate operator procedures.
