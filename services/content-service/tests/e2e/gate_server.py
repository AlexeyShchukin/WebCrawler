"""HTTP barrier service for the disposable acceptance stack only."""

from aiohttp import web
from gates import GateRegistry

REGISTRY = web.AppKey("registry", GateRegistry)


def keys(request: web.Request) -> tuple[str, str]:
    return request.match_info["stage"], request.match_info["identity"]


async def health(_request: web.Request) -> web.Response:
    return web.json_response({"status": "ready"})


async def arm(request: web.Request) -> web.Response:
    try:
        request.app[REGISTRY].arm(*keys(request))
    except ValueError as error:
        raise web.HTTPConflict(text="Gate already armed") from error
    return web.Response(status=201)


async def hit(request: web.Request) -> web.Response:
    await request.app[REGISTRY].hit(*keys(request))
    return web.Response(status=204)


async def reached(request: web.Request) -> web.Response:
    try:
        await request.app[REGISTRY].reached(*keys(request))
    except KeyError as error:
        raise web.HTTPNotFound(text="Unknown gate") from error
    return web.Response(status=204)


async def release(request: web.Request) -> web.Response:
    try:
        request.app[REGISTRY].release(*keys(request))
    except KeyError as error:
        raise web.HTTPNotFound(text="Unknown gate") from error
    return web.Response(status=204)


def create_app() -> web.Application:
    app = web.Application()
    app[REGISTRY] = GateRegistry()
    app.add_routes([
        web.get("/health", health),
        web.post("/gates/{stage}/{identity}/arm", arm),
        web.post("/gates/{stage}/{identity}/hit", hit),
        web.get("/gates/{stage}/{identity}/reached", reached),
        web.post("/gates/{stage}/{identity}/release", release),
    ])
    return app


if __name__ == "__main__":
    web.run_app(create_app(), host="0.0.0.0", port=8081)
