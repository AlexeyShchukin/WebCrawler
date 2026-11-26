# Content Service

Consumes fetched HTML pages, extracts text, links, and keywords, persists content data, and indexes pages in Elasticsearch. It also exposes internal read-only search and page-detail endpoints for the API Service.

## Outbox retry state

Pending events with a temporary publication error are retried individually, with exponential delays capped at 30 seconds. A bad route therefore does not prevent other ready events from being published. An event whose exchange is not configured or whose payload cannot be serialized is retained with `failed_at` and `last_publish_error` set; it requires operator review.

After correcting the cause, an operator can re-enable one retained event in `content_db` using its known event ID:

```sql
UPDATE outbox_events
SET failed_at = NULL, next_attempt_at = NULL, last_publish_error = NULL
WHERE event_id = :event_id AND published_at IS NULL AND failed_at IS NOT NULL;
```

Publication is at least once; downstream consumers must remain idempotent.
