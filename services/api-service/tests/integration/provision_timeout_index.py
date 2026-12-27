"""Provision the disposable search index used by the Compose timeout test."""

import asyncio

from crawler_content.search.client import SearchClient
from elasticsearch import AsyncElasticsearch


async def main():
    client = AsyncElasticsearch("http://elasticsearch:9200", max_retries=0)
    try:
        await SearchClient(client, "crawler-pages-v1").ensure_index()
        result = await client.indices.get_settings(index="crawler-pages-v1", flat_settings=True)
        print(result["crawler-pages-v1"]["settings"]["index.uuid"])
    finally:
        await client.close()


asyncio.run(main())
