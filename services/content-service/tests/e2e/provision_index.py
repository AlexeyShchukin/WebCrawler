"""Create the disposable S10 index and expose its UUID to test replicas."""

import asyncio
from pathlib import Path

from elasticsearch import AsyncElasticsearch

from crawler_content.search.client import SearchClient


async def main() -> None:
    client = AsyncElasticsearch("http://elasticsearch:9200", max_retries=0)
    try:
        await SearchClient(client, "content-e2e-pages").ensure_index()
        settings = await client.indices.get_settings(index="content-e2e-pages", flat_settings=True)
        Path("/shared/index_uuid").write_text(settings["content-e2e-pages"]["settings"]["index.uuid"], encoding="utf-8")
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
