# API Service

Public FastAPI service for crawl creation, crawl status, page metadata, and full-text search.

The service calls Frontier for crawl operations and Content for search and page details. It does not connect directly to another service's database or to Elasticsearch.

Set `ADMIN_API_KEY` and `FRONTIER_INTERNAL_URL` before creating crawls. Send
`POST /crawls` with the `X-API-Key` header and a JSON body such as
`{"start_urls": ["https://example.com/"]}`. The response contains a `crawl_id`.
The API key is required for this administrative operation.

Retrieve crawl state and URL counters with `GET /crawls/{crawl_id}`. This
read-only endpoint does not require an API key; an unknown crawl returns 404.
