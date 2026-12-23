# Web Crawler

An event-driven web crawler built from four Python microservices.

The system crawls public HTML pages, stores raw content in object storage, stores the link graph and extracted keywords, and provides full-text search.

Architecture, service responsibilities, and the delivery plan are documented in [docs/architecture.md](docs/architecture.md).

## Development environments

Each service is an independent Python project with its own `pyproject.toml`,
`uv.lock`, and `.venv`. Run commands from the service directory:

```powershell
cd services/frontier-service
uv sync --all-groups
```

`shared-contracts` is a local editable dependency shared by the services. It contains only typed RabbitMQ message models.

## Services

- [`api-service`](services/api-service/README.md): public API for crawl control, status, and search.
- `frontier-service`: URL scheduling, deduplication, and link graph storage.
- `fetcher-service`: scalable HTTP worker.
- `content-service`: HTML extraction, keyword persistence, and search indexing.

## Local API

Copy `.env.example` to `.env` and configure local credentials. Before starting
the service stack, complete the database bootstrap and verified Elasticsearch
index provisioning in the [Content startup guide](services/content-service/README.md#configuration-and-startup).
Then start the API and its dependencies from the repository root:

```powershell
docker compose --env-file .env --profile services up -d --build api
```

The public API is available at `http://127.0.0.1:8000`. See the
[API Service guide](services/api-service/README.md) for configuration, endpoint
examples, rate limits, and error responses. Its `/health` endpoint checks the API
process; `/docs` and `/openapi.json` describe the HTTP interface.
