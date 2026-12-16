"""Extend Fetcher's isolated origin with a small deterministic crawl graph."""

import sys
from collections import Counter, defaultdict

from aiohttp import web

sys.path.insert(0, "/test")
from fixture_server import create_app

COUNTS = web.AppKey("graph_counts", dict)


async def graph(request: web.Request) -> web.Response:
    case = request.match_info["case"]
    node = request.match_info["node"]
    counts = request.app[COUNTS][case]
    if node == "observations":
        return web.json_response(dict(counts))
    if node not in {"start", "root", "child", "invalid-unicode", "cyrillic"}:
        raise web.HTTPNotFound()
    counts[node] += 1
    if node == "invalid-unicode":
        return web.Response(body=b'<meta charset="utf-7"><p>+2AA-</p>', content_type="text/html")
    if node == "cyrillic":
        document = '<title>Привет</title><p>Привет мир</p><a href="cyrillic">self</a>'
        return web.Response(body=document.encode("windows-1251"),
                            headers={"Content-Type": "text/html; charset=WINDOWS-1251"})
    if node == "start":
        raise web.HTTPFound(location=f"/graph/{case}/root")
    links = ('<a href="start">self</a><a href="child">child</a>'
             '<a href="child#duplicate">duplicate</a><a href="http://outside.invalid/x">outside</a>'
             if node == "root" else '<a href="start">cycle</a>')
    document = (f"<html xmlns=\"http://www.w3.org/1999/xhtml\"><head>"
                f"<title>{node} quartzfixture</title></head>"
                f"<body>quartzfixture searchable content {links}</body></html>")
    return web.Response(text=document, content_type="text/html" if node == "root" else "application/xhtml+xml")


if __name__ == "__main__":
    app = create_app()
    app[COUNTS] = defaultdict(Counter)
    app.router.add_get("/graph/{case}/{node}", graph)
    web.run_app(app, host="0.0.0.0", port=8080)
