"""Test-only launcher for the unmodified Content components at Git revision 334719c.

That revision predates managed lifecycle/deployment; this is a fixture, not a
representation of a historical production deployment.
"""

import asyncio

import uvicorn

from crawler_content.app import create_app
from crawler_content.application.persistence import ContentPersistence
from crawler_content.application.processing import ContentProcessor
from crawler_content.database import create_engine, create_session_factory
from crawler_content.domain.extraction import extract_html
from crawler_content.domain.types import ExtractionLimits
from crawler_content.messaging.outbox import OutboxPublisher
from crawler_content.messaging.subscriptions import open_subscription
from crawler_content.search.client import open_search_client
from crawler_content.search.projection import SearchProjection
from crawler_content.settings import ContentSettings
from crawler_content.storage import ObjectStorage


async def main():
    settings = ContentSettings()
    engine = create_engine(settings)
    sessions = create_session_factory(engine)
    stop = asyncio.Event()
    try:
        async with ObjectStorage(settings) as storage, open_search_client(settings) as search:
            persistence = ContentPersistence(sessions)

            async def extract(body, content_type, url):
                return await asyncio.to_thread(extract_html, body, url, content_type, ExtractionLimits())

            processor = ContentProcessor(persistence, storage, SearchProjection(persistence, search), extract, 50)
            original = processor.process

            async def observed(event):
                result = await original(event)
                print(f"PV5_LEGACY_PROCESSED {event.event_id} {result}", flush=True)
                return result

            processor.process = observed
            async with open_subscription(settings.rabbitmq_url, processor, prefetch_count=4, concurrency=4) as subscription:
                exchange = await subscription.publisher_channel.get_exchange("crawler.topic", ensure=True)
                publisher = OutboxPublisher(sessions, {"crawler.topic": exchange})
                worker = asyncio.create_task(publisher.run(stop, 0.1))
                app = create_app(session_factory=sessions, search_client=search)
                server = uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=8000, log_level="warning"))
                server_task = asyncio.create_task(server.serve())
                try:
                    while not server.started:
                        if server_task.done():
                            await server_task
                            raise RuntimeError("Legacy HTTP server stopped before startup")
                        await asyncio.sleep(0.1)
                    print("PV5_LEGACY_READY", flush=True)
                    await server_task
                finally:
                    stop.set()
                    worker.cancel()
                    await asyncio.gather(worker, return_exceptions=True)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
