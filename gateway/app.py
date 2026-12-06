import asyncio
import logging
from contextlib import asynccontextmanager

import anyio
import asyncpg
import httpx
from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis
from starlette.responses import JSONResponse, Response

from .cache import SemanticCache
from .config import Settings
from .ledger import Ledger
from .providers import Providers
from .request import Completion
from .service import Exchange, error_body

log = logging.getLogger(__name__)


async def recover_reservations(ledger):
    while True:
        try:
            await ledger.recover()
        except Exception as exc:
            log.error("Reservation recovery failed (%s)", type(exc).__name__)
        await asyncio.sleep(60)


class CompletionResponse(Response):
    def __init__(self, exchange):
        super().__init__()
        self.exchange = exchange

    async def __call__(self, scope, receive, send):
        async with anyio.create_task_group() as tasks:
            async def watch_disconnect():
                while (await receive())["type"] != "http.disconnect":
                    pass
                tasks.cancel_scope.cancel()

            tasks.start_soon(watch_disconnect)
            await self.exchange.run(scope, receive, send)
            tasks.cancel_scope.cancel()


def create_app(settings=None):
    @asynccontextmanager
    async def lifespan(app):
        config = settings or Settings.load()
        async with (
            asyncpg.create_pool(config.database, min_size=1, max_size=16, command_timeout=4) as db,
            Redis.from_url(config.redis, protocol=2, socket_timeout=1, socket_connect_timeout=1) as redis,
            httpx.AsyncClient(timeout=None, follow_redirects=False) as http,
        ):
            ledger = Ledger(db)
            cache = SemanticCache(redis, config)
            await ledger.initialize()
            await cache.initialize()
            app.state.services = (ledger, cache, redis, Providers(http), config)
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(recover_reservations, ledger)
                yield
                tasks.cancel_scope.cancel()

    app = FastAPI(title="AI Model Gateway", version="0.1.0", lifespan=lifespan)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request, exc):
        return JSONResponse(error_body("invalid_request", "Invalid chat completion request"), status_code=422)

    @app.get("/healthz")
    async def health(request: Request):
        ledger, _, redis, _, _ = request.app.state.services
        try:
            await ledger.pool.fetchval("SELECT 1")
            await redis.ping()
        except Exception:
            return JSONResponse({"status": "unavailable"}, status_code=503)
        return {"status": "ready"}

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        return Response(generate_latest(), headers={"content-type": CONTENT_TYPE_LATEST})

    @app.post("/v1/chat/completions", response_model=None)
    async def complete(
        request: Request, body: Completion, authorization: str = Header(""),
        x_semantic_cache: str = Header(""),
    ):
        scheme, _, secret = authorization.partition(" ")
        if scheme.lower() != "bearer" or not 16 <= len(secret) <= 256:
            return JSONResponse(error_body("invalid_api_key", "Invalid API key"), status_code=401,
                                headers={"WWW-Authenticate": "Bearer"})
        exchange = Exchange(*request.app.state.services, body, secret, x_semantic_cache.lower() == "allow")
        return CompletionResponse(exchange)

    return app


app = create_app()
