# API Service

Public FastAPI service for crawl creation, crawl status, page metadata, and full-text search.

The service calls Frontier for crawl operations and Content for search and page details. It does not connect directly to another service's database or to Elasticsearch.

Set `ADMIN_API_KEY` and `FRONTIER_INTERNAL_URL` before creating crawls. Send
`POST /crawls` with the `X-API-Key` header and a JSON body such as
`{"start_urls": ["https://example.com/"]}`. The response contains a `crawl_id`.
The API key is required for this administrative operation.

Retrieve crawl state and URL counters with `GET /crawls/{crawl_id}`. This
read-only endpoint does not require an API key; an unknown crawl returns 404.

Search indexed pages with `GET /search?q=...`. Search is public; Content's
response includes result highlights and pagination metadata. Optional `limit`
(1–100, default 20) and `offset` (0–9999, default 0) select the page; their
sum must not exceed 10000.

Retrieve page metadata and keywords with `GET /pages/{page_id}`. This read-only
endpoint currently does not require an API key; an unknown page returns 404.
