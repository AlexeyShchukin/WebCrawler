"""Synthetic origin that records which isolated Fetcher replica made each request."""

import asyncio
import time
from collections import Counter, defaultdict

from aiohttp import web
from fixture_server import create_app
from graph_origin import COUNTS, graph

ARRIVALS = web.AppKey("replica_arrivals", dict)


async def replica_page(request: web.Request) -> web.Response:
    case = request.match_info["case"]
    node = request.match_info["node"]
    arrivals = request.app[ARRIVALS][case]
    if node == "observations":
        return web.json_response(arrivals)
    if not node.isdecimal():
        raise web.HTTPNotFound()
    peer = request.transport.get_extra_info("peername")
    arrivals.append({"node": node, "peer": peer[0], "time": time.monotonic()})
    await asyncio.sleep(0.2)
    return web.Response(text=f"<html><title>replica {node}</title><p>replica test</p></html>",
                        content_type="text/html")


if __name__ == "__main__":
    app = create_app()
    app[COUNTS] = defaultdict(Counter)
    app[ARRIVALS] = defaultdict(list)
    app.router.add_get("/graph/{case}/{node}", graph)
    app.router.add_get("/replica/{case}/{node}", replica_page)
    web.run_app(app, host="0.0.0.0", port=8080)
