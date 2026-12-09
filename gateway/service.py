import json
import logging
import time
import uuid
from asyncio import TimeoutError, timeout_at, get_running_loop
from contextlib import aclosing

from anyio import move_on_after
from redis.exceptions import RedisError
from starlette.responses import JSONResponse, Response

from . import metrics
from .limits import retry_after
from .providers import UpstreamError

log = logging.getLogger(__name__)


def error_body(code, message):
    return {"error": {"type": "gateway_error", "code": code, "message": message}}


class Exchange:
    def __init__(self, ledger, cache, redis, providers, settings, request, token, cache_enabled):
        self.ledger = ledger
        self.cache = cache
        self.redis = redis
        self.providers = providers
        self.settings = settings
        self.request = request
        self.token = token
        self.cache_enabled = cache_enabled
        self.id = uuid.uuid4()
        self.created = int(time.time())
        self.started = get_running_loop().time()
        self.deadline = self.started + settings.deadline
        self.committed = False
        self.reservation_started = False
        self.result = "cancelled"

    async def run(self, scope, receive, send):
        try:
            async with timeout_at(self.deadline):
                await self.execute(scope, receive, send)
        except TimeoutError:
            await self.handle_failure(UpstreamError(504, False), scope, receive, send)
        finally:
            if self.reservation_started:
                with move_on_after(6, shield=True) as cleanup:
                    try:
                        await self.ledger.settle(self.id)
                    except Exception as exc:
                        log.error("Settlement delayed for request %s (%s)", self.id, type(exc).__name__)
                if cleanup.cancel_called:
                    log.error("Settlement timed out for request %s", self.id)
            metrics.REQUESTS.labels(self.result).inc()
            metrics.DURATION.labels(str(self.request.stream).lower()).observe(
                get_running_loop().time() - self.started,
            )

    async def respond(self, scope, receive, send, status, body, headers=None):
        await JSONResponse(body, status_code=status,
                           headers={"x-request-id": str(self.id), **(headers or {})})(scope, receive, send)

    async def execute(self, scope, receive, send):
        tenant = await self.ledger.authenticate(self.token)
        if not tenant:
            self.result = "unauthorized"
            await self.respond(scope, receive, send, 401, error_body("invalid_api_key", "Invalid API key"),
                               {"WWW-Authenticate": "Bearer"})
            return
        try:
            wait = await retry_after(self.redis, tenant["id"], tenant["rpm"])
        except RedisError:
            self.result = "unavailable"
            await self.respond(scope, receive, send, 503, error_body("limiter_unavailable", "Rate limiter unavailable"))
            return
        if wait:
            self.result = "rate_limit"
            await self.respond(scope, receive, send, 429, error_body("rate_limit", "Tenant rate limit reached"),
                               {"Retry-After": str(wait)})
            return

        prepared = self.cache.prepare(tenant["id"], self.request) if self.cache_enabled else None
        if prepared is not None:
            try:
                cached = await self.cache.get(prepared)
                if cached is not None:
                    self.result = "cache_hit"
                    cached.update(id=f"chatcmpl-{self.id}", created=self.created)
                    await self.respond(scope, receive, send, 200, cached, {"x-cache": "HIT"})
                    return
            except RedisError:
                metrics.CACHE.labels("error").inc()

        quotes = [self.request.quote(provider) for provider in self.settings.providers]
        self.reservation_started = True
        if not await self.ledger.reserve(self.id, tenant["id"], sum(quotes)):
            self.reservation_started = False
            self.result = "budget"
            metrics.BUDGET.inc()
            await self.respond(scope, receive, send, 402, error_body("budget_exceeded", "Tenant budget exhausted"))
            return

        failure = UpstreamError(504, False)
        for index, (provider, quote) in enumerate(zip(self.settings.providers, quotes)):
            attempt_deadline = min(self.deadline, get_running_loop().time() + self.settings.attempt_timeout)
            if get_running_loop().time() >= self.deadline:
                break
            await self.ledger.dispatch(self.id, provider.name, quote)
            if index:
                metrics.FAILOVER.inc()
            try:
                async with timeout_at(attempt_deadline):
                    if self.request.stream:
                        await self.forward_stream(provider, send)
                    else:
                        data = await self.providers.complete(provider, self.request, self.settings.attempt_timeout)
                        await self.record_usage(provider, data.get("usage"))
            except (UpstreamError, TimeoutError) as exc:
                failure = exc if isinstance(exc, UpstreamError) else UpstreamError(504, True)
                metrics.ATTEMPTS.labels(provider.name, "timeout" if failure.status == 504 else "error").inc()
                if failure.unbilled:
                    await self.ledger.record_usage(self.id, provider.name, 0)
                if self.committed or not failure.retryable:
                    break
                continue

            metrics.ATTEMPTS.labels(provider.name, "ok").inc()
            self.result = "ok"
            if self.request.stream:
                await send({"type": "http.response.body", "body": b"data: [DONE]\n\n"})
            else:
                data.update(id=f"chatcmpl-{self.id}", model=self.request.model, created=self.created)
                if prepared is not None and index == 0 and data["choices"][0].get("finish_reason") == "stop":
                    try:
                        await self.cache.put(prepared, {**data, "usage": {
                            "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
                        }})
                    except RedisError:
                        metrics.CACHE.labels("error").inc()
                await self.respond(scope, receive, send, 200, data, {"x-cache": "MISS" if prepared else "BYPASS"})
            return
        await self.handle_failure(failure, scope, receive, send)

    async def record_usage(self, provider, usage):
        if usage:
            tokens = (usage.get("prompt_tokens"), usage.get("completion_tokens"))
            # LiteLLM normalizes an absent usage object to zero tokens.
            if all(type(value) is int and 0 <= value <= 10_000_000 for value in tokens) and tokens[0] > 0:
                await self.ledger.record_usage(self.id, provider.name, provider.cost(*tokens))

    async def forward_stream(self, provider, send):
        usage = None
        pending_finish = None
        first = True
        async with aclosing(self.providers.stream(provider, self.request)) as stream:
            async for chunk in stream:
                if chunk.get("usage") is not None:
                    usage = chunk["usage"]
                    await self.record_usage(provider, usage)
                choices = chunk.get("choices", [])
                if not choices:
                    continue
                choice = choices[0]
                content = choice.get("delta", {}).get("content")
                if content:
                    if first:
                        first = False
                        elapsed = get_running_loop().time() - self.started
                        metrics.FIRST_CONTENT.observe(elapsed)
                        response = Response(media_type="text/event-stream", headers={
                            "Cache-Control": "no-cache", "X-Accel-Buffering": "no",
                            "x-request-id": str(self.id),
                            "Server-Timing": f"first-content;dur={elapsed * 1000:.3f}",
                        })
                        headers = [(name, value) for name, value in response.raw_headers if name != b"content-length"]
                        self.committed = True
                        await send({"type": "http.response.start", "status": 200, "headers": headers})
                    await self.send_chunk(send, {"choices": [{"index": 0, "delta": {"content": content},
                                                              "finish_reason": None}]})
                if choice.get("finish_reason"):
                    pending_finish = choice["finish_reason"]
        if first or pending_finish is None:
            raise UpstreamError(502, True)
        await self.send_chunk(send, {"choices": [{"index": 0, "delta": {}, "finish_reason": pending_finish}]})
        if usage is not None:
            await self.send_chunk(send, {"choices": [], "usage": usage})

    async def send_chunk(self, send, data):
        data.update(id=f"chatcmpl-{self.id}", model=self.request.model,
                    object="chat.completion.chunk", created=self.created)
        await send({"type": "http.response.body", "body": encode_sse(data), "more_body": True})

    async def handle_failure(self, failure, scope, receive, send):
        if self.committed:
            self.result = "stream_interrupted"
            metrics.INTERRUPTIONS.inc()
            body = error_body("upstream_stream_interrupted", "Upstream stream interrupted")
            await send({"type": "http.response.body", "body": encode_sse(body)})
        else:
            self.result = "upstream_error"
            status = {504: 504, 429: 503, 400: 400, 422: 400}.get(failure.status, 502)
            headers = {"Retry-After": failure.retry_after} if failure.retry_after else None
            await self.respond(scope, receive, send, status,
                               error_body("upstream_error", "Upstream could not complete the request"), headers)


def encode_sse(data):
    return b"data: " + json.dumps(data, separators=(",", ":")).encode() + b"\n\n"
